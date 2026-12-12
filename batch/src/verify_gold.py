from pathlib import Path
from pyspark.sql import SparkSession

ROOT=Path(__file__).resolve().parents[1]
tables=["failure_summary","failure_type_analysis","product_analysis","product_metrics"]
spark=SparkSession.builder.appName("FactoryPulse_Gold_Verification").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
try:
    for table in tables:
        path=ROOT/"data"/"gold"/table
        if not path.exists(): raise FileNotFoundError(f"Gold output not found: {path}. Run python main.py first.")
        df=spark.read.parquet(str(path))
        print(f"\n===== {table.upper()} ====="); print("Records:",df.count()); df.show(truncate=False)
finally: spark.stop()
