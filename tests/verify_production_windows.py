"""Cross-check the driver's Parquet windows against bronze rows for a run."""
import argparse
from collections import Counter
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq


def verify(root, run_id):
    batches = events = 0
    for folder in (root / "bronze/production").glob("batch_id=*"):
        files = list(folder.glob("plant_id=*/part-?????.snappy.parquet"))
        if not files:
            continue
        expected = Counter()
        matched = 0
        for file in files:
            table = pq.ParquetFile(file).read(columns=["load_test_run_id", "event_time", "event"])
            plant = file.parent.name.split("=", 1)[1]
            for row in table.to_pylist():
                matched += row["load_test_run_id"] == run_id
                start = row["event_time"].replace(second=0, microsecond=0)
                expected[plant, start, start + timedelta(minutes=1), row["event"]] += 1
        if not matched:
            continue
        window_file = root / "silver/production_windows" / folder.name / "part-00000.snappy.parquet"
        actual = Counter()
        for row in pq.ParquetFile(window_file).read().to_pylist():
            window = row["window"]
            key = row["plant_id"], window["start"], window["end"], row["event"]
            if key in actual:
                raise ValueError(f"Duplicate window in {folder.name}")
            actual[key] = row["event_count"]
        if expected != actual:
            raise ValueError(f"Window mismatch in {folder.name}")
        batches += 1
        events += matched
    if not events:
        raise ValueError("No matching production events")
    print(f"run_id={run_id} verified_batches={batches} production_events={events}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("--root", type=Path, default=Path("/opt/factorypulse/data"))
    args = parser.parse_args()
    verify(args.root, args.run_id)
