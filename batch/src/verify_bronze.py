
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify_Bronze")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("output/bronze/ai4i2020")

print("Total Records:", df.count())
print("Total Columns:", len(df.columns))

df.printSchema()
df.show(5, truncate=False)

spark.stop()
