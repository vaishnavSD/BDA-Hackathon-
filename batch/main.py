
import subprocess
import sys
from pathlib import Path

BATCH_DIR = Path(__file__).resolve().parent

steps = [
    ("BRONZE", BATCH_DIR / "src" / "bronze.py"),
    ("SILVER", BATCH_DIR / "src" / "silver.py"),
    ("GOLD", BATCH_DIR / "src" / "gold.py")
]

for name, script in steps:

    print(f"\n{'=' * 50}")
    print(f"Starting {name} Layer")
    print(f"{'=' * 50}")

    result = subprocess.run(
        [sys.executable, str(script)],
        cwd=str(BATCH_DIR)
    )

    if result.returncode != 0:
        print(f"\n{name} Layer Failed!")
        sys.exit(result.returncode)

    print(f"\n{name} Layer Completed Successfully!")

print("\nFactoryPulse Batch ETL Completed Successfully!")
