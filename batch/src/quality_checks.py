"""Fail-fast quality gate between Silver and Gold."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

ROOT=Path(__file__).resolve().parents[1]
path=ROOT/"data"/"silver"/"ai4i2020"
spark=SparkSession.builder.appName("FactoryPulse_Silver_Quality_Gate").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
try:
    if not path.exists(): raise FileNotFoundError(f"Silver dataset missing: {path}")
    df=spark.read.parquet(str(path))
    total=df.count()
    if total==0: raise ValueError("Silver dataset is empty.")
    required=["udi","product_id","product_type","machine_failure","air_temperature_c","process_temperature_c"]
    missing=[name for name in required if name not in df.columns]
    if missing: raise ValueError(f"Missing required Silver columns: {missing}")
    nulls={name:df.filter(col(name).isNull()).count() for name in required}
    bad={name,count for name,count in nulls.items() if count}
    if bad: raise ValueError(f"Null values found in required columns: {bad}")
    duplicate_count=total-df.select("udi").distinct().count()
    if duplicate_count: raise ValueError(f"Duplicate UDI records remain: {duplicate_count}")
    invalid=df.filter(~col("machine_failure").isin(0,1)).count()
    if invalid: raise ValueError(f"Invalid machine_failure values: {invalid}")
    print({"quality_status":"PASS","records":total,"duplicate_udi":duplicate_count,"required_nulls":nulls})
finally: spark.stop()
