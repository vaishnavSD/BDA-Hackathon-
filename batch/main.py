
import subprocess
import sys
from pathlib import Path

BATCH_DIR = Path(__file__).resolve().parent

STEPS = [
    ("BRONZE", BATCH_DIR / "src" / "bronze.py"),
    ("SILVER", BATCH_DIR / "src" / "silver.py"),
    ("QUALITY GATE", BATCH_DIR / "src" / "quality_checks.py"),
    ("GOLD", BATCH_DIR / "src" / "gold.py"),
]


def main():
    for name, script in STEPS:
        print(f"\n{'=' * 50}")
        print(f"Starting {name}")
        print(f"{'=' * 50}")

        result = subprocess.run(
            [sys.executable, str(script)],
            cwd=str(BATCH_DIR),
            check=False,
        )

        if result.returncode != 0:
            print(f"\n{name} failed.")
            return result.returncode

        print(f"\n{name} completed successfully.")

    print("\nFactoryPulse Batch ETL completed successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
