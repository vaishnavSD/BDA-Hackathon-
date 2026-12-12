from pathlib import Path
from pyspark.sql import SparkSession

ROOT=Path(__file__).resolve().parents[1]
path=ROOT/"data"/"bronze"/"ai4i2020"
spark=SparkSession.builder.appName("Verify_Bronze").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
try:
    if not path.exists(): raise FileNotFoundError(f"Bronze output not found: {path}. Run python main.py first.")
    df=spark.read.parquet(str(path))
    print("Total Records:",df.count()); print("Total Columns:",len(df.columns)); df.printSchema(); df.show(5,truncate=False)
finally: spark.stop()
