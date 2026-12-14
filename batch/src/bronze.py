
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

# Project root: BDA-Hackathon-
PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

# Input and output paths
input_path = os.path.join(
    PROJECT_ROOT, "data", "raw", "ai4i2020.csv"
)

output_path = os.path.join(
    PROJECT_ROOT, "data", "bronze", "ai4i2020"
)

spark = (
    SparkSession.builder
    .appName("FactoryPulse_Bronze_ETL")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    if not os.path.exists(input_path):
        raise FileNotFoundError(
            f"Input dataset not found: {input_path}"
        )

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    if not df.columns:
        raise ValueError(f"Input dataset has no columns: {input_path}")

    df = (
        df.withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
    )

    print("\n========== SOURCE DATA ==========")
    print("Total Records:", df.count())
    print("Total Columns:", len(df.columns))

    df.printSchema()
    df.show(5, truncate=False)

    print("\nWriting Bronze Data...")

    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print("\nBronze Layer Created Successfully!")

    bronze_df = spark.read.parquet(output_path)

    print("Bronze Records:", bronze_df.count())
    bronze_df.show(5, truncate=False)

except Exception as e:
    print("\nBRONZE ETL FAILED")
    print("Error:", str(e))
    raise

finally:
    spark.stop()
