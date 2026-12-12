from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("FactoryPulse_Gold_Verification")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

tables = [
    "failure_summary",
    "failure_type_analysis",
    "product_analysis",
    "product_metrics"
]

for table in tables:
    path = f"output/gold/{table}"

    df = spark.read.parquet(path)

    print(f"\n===== {table.upper()} =====")
    print("Records:", df.count())
    df.show(truncate=False)

spark.stop()