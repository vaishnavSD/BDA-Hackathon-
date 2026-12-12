
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count, sum, avg, round, desc
)

# Project root: BDA-Hackathon-/batch
PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

# Input and output paths
silver_path = os.path.join(
    PROJECT_ROOT, "data", "silver", "ai4i2020"
)

gold_path = os.path.join(
    PROJECT_ROOT, "data", "gold"
)

spark = (
    SparkSession.builder
    .appName("FactoryPulse_Gold_ETL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # 1. Read Silver Data
    if not os.path.exists(silver_path):
        raise FileNotFoundError(
            f"Silver data not found: {silver_path}"
        )

    df = spark.read.parquet(silver_path)

    print("Silver Records:", df.count())

    # GOLD 1: Overall Failure Summary
    failure_summary = df.agg(
        count("*").alias("total_records"),
        sum("machine_failure").alias("total_failures"),
        round(avg("machine_failure") * 100, 2)
        .alias("failure_rate_percent")
    )

    failure_summary.show()

    failure_summary.write.mode("overwrite").parquet(
        os.path.join(gold_path, "failure_summary")
    )

    # GOLD 2: Failure Type Analysis
    failure_analysis = df.agg(
        sum("tool_wear_failure").alias("tool_wear_failures"),
        sum("heat_dissipation_failure").alias("heat_dissipation_failures"),
        sum("power_failure").alias("power_failures"),
        sum("overstrain_failure").alias("overstrain_failures"),
        sum("random_failure").alias("random_failures")
    )

    failure_analysis.show()

    failure_analysis.write.mode("overwrite").parquet(
        os.path.join(gold_path, "failure_type_analysis")
    )

    # GOLD 3: Product Type Analysis
    product_analysis = (
        df.groupBy("product_type")
        .agg(
            count("*").alias("total_records"),
            sum("machine_failure").alias("total_failures"),
            round(avg("rotational_speed_rpm"), 2).alias("avg_rpm"),
            round(avg("torque_nm"), 2).alias("avg_torque"),
            round(avg("tool_wear_min"), 2).alias("avg_tool_wear"),
            round(avg("air_temperature_c"), 2).alias("avg_temperature_c")
        )
        .orderBy("product_type")
    )

    product_analysis.show()

    product_analysis.write.mode("overwrite").parquet(
        os.path.join(gold_path, "product_analysis")
    )

    # GOLD 4: Product Metrics
    product_metrics = (
        df.groupBy("product_id", "product_type")
        .agg(
            count("*").alias("record_count"),
            sum("machine_failure").alias("failure_count"),
            round(avg("air_temperature_c"), 2).alias("avg_temperature_c"),
            round(avg("process_temperature_c"), 2).alias("avg_process_temperature_c"),
            round(avg("rotational_speed_rpm"), 2).alias("avg_rpm"),
            round(avg("torque_nm"), 2).alias("avg_torque"),
            round(avg("tool_wear_min"), 2).alias("avg_tool_wear")
        )
        .orderBy(desc("failure_count"))
    )

    product_metrics.show(10, truncate=False)

    product_metrics.write.mode("overwrite").parquet(
        os.path.join(gold_path, "product_metrics")
    )

    print("\nAll Gold tables created successfully!")

finally:
    spark.stop()
