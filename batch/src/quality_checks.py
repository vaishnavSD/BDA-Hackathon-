"""Fail-fast quality gate between Silver and Gold."""
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from metrics import publish_batch_metrics

ROOT = Path(__file__).resolve().parents[1]
SILVER_PATH = ROOT / "data" / "silver" / "ai4i2020"
REQUIRED_COLUMNS = [
    "udi",
    "product_id",
    "product_type",
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
    "air_temperature_k",
    "process_temperature_k",
    "air_temperature_c",
    "process_temperature_c",
    "rotational_speed_rpm",
    "torque_nm",
    "tool_wear_min",
]
FAILURE_COLUMNS = [
    "machine_failure",
    "tool_wear_failure",
    "heat_dissipation_failure",
    "power_failure",
    "overstrain_failure",
    "random_failure",
]


def main():
    spark = (
        SparkSession.builder
        .appName("FactoryPulse_Silver_Quality_Gate")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if not SILVER_PATH.exists():
            raise FileNotFoundError(f"Silver dataset missing: {SILVER_PATH}")

        df = spark.read.parquet(str(SILVER_PATH))
        missing = [name for name in REQUIRED_COLUMNS if name not in df.columns]
        if missing:
            raise ValueError(f"Missing required Silver columns: {missing}")

        total = df.count()
        if total == 0:
            raise ValueError("Silver dataset is empty.")

        nulls = {
            name: df.filter(col(name).isNull()).count()
            for name in REQUIRED_COLUMNS
        }
        invalid_nulls = {name: count for name, count in nulls.items() if count}
        if invalid_nulls:
            raise ValueError(f"Null values found in required columns: {invalid_nulls}")

        duplicate_count = total - df.select("udi").distinct().count()
        if duplicate_count:
            raise ValueError(f"Duplicate UDI records remain: {duplicate_count}")

        invalid_failure_values = {
            name: df.filter(~col(name).isin(0, 1)).count()
            for name in FAILURE_COLUMNS
        }
        invalid_failure_values = {
            name: count
            for name, count in invalid_failure_values.items()
            if count
        }
        if invalid_failure_values:
            raise ValueError(
                f"Invalid failure flag values: {invalid_failure_values}"
            )

        invalid_sensor_values = df.filter(
            (col("air_temperature_k") <= 0)
            | (col("process_temperature_k") <= 0)
            | (col("rotational_speed_rpm") <= 0)
            | (col("torque_nm") < 0)
            | (col("tool_wear_min") < 0)
        ).count()
        if invalid_sensor_values:
            raise ValueError(
                f"Invalid sensor values found: {invalid_sensor_values}"
            )

        checks = len(REQUIRED_COLUMNS) + len(FAILURE_COLUMNS) + 4
        publish_batch_metrics(dq_checks=checks)
        print(json.dumps({
            "quality_status": "PASS",
            "records": total,
            "checks": checks,
            "duplicate_udi": duplicate_count,
            "required_nulls": nulls,
            "invalid_failure_values": invalid_failure_values,
            "invalid_sensor_values": invalid_sensor_values,
        }, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
