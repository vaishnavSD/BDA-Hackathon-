
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round, lit

# Project root: BDA-Hackathon-/batch
PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

# Bronze input and Silver output paths
bronze_path = os.path.join(
    PROJECT_ROOT, "data", "bronze", "ai4i2020"
)

silver_path = os.path.join(
    PROJECT_ROOT, "data", "silver", "ai4i2020"
)

# 1. Spark Session
spark = (
    SparkSession.builder
    .appName("FactoryPulse_Silver_ETL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # 2. Read Bronze Data
    if not os.path.exists(bronze_path):
        raise FileNotFoundError(
            f"Bronze data not found: {bronze_path}"
        )

    bronze_df = spark.read.parquet(bronze_path)

    print("Bronze Records:", bronze_df.count())

    # 3. Rename Columns
    df = bronze_df.withColumnRenamed(
        "UDI", "udi"
    ).withColumnRenamed(
        "Product ID", "product_id"
    ).withColumnRenamed(
        "Type", "product_type"
    ).withColumnRenamed(
        "Air temperature [K]", "air_temperature_k"
    ).withColumnRenamed(
        "Process temperature [K]", "process_temperature_k"
    ).withColumnRenamed(
        "Rotational speed [rpm]", "rotational_speed_rpm"
    ).withColumnRenamed(
        "Torque [Nm]", "torque_nm"
    ).withColumnRenamed(
        "Tool wear [min]", "tool_wear_min"
    ).withColumnRenamed(
        "Machine failure", "machine_failure"
    ).withColumnRenamed(
        "TWF", "tool_wear_failure"
    ).withColumnRenamed(
        "HDF", "heat_dissipation_failure"
    ).withColumnRenamed(
        "PWF", "power_failure"
    ).withColumnRenamed(
        "OSF", "overstrain_failure"
    ).withColumnRenamed(
        "RNF", "random_failure"
    )

    # 4. Remove Duplicate Records
    df = df.dropDuplicates(["udi"])

    # 5. Handle Null Values
    required_columns = [
        "udi", "product_id", "product_type",
        "air_temperature_k", "process_temperature_k",
        "rotational_speed_rpm", "torque_nm",
        "tool_wear_min", "machine_failure"
    ]

    df = df.dropna(subset=required_columns)

    # 6. Validate Sensor Values
    df = df.filter(
        (col("air_temperature_k") > 0) &
        (col("process_temperature_k") > 0) &
        (col("rotational_speed_rpm") > 0) &
        (col("torque_nm") >= 0) &
        (col("tool_wear_min") >= 0)
    )

    # 7. Kelvin to Celsius
    df = df.withColumn(
        "air_temperature_c",
        round(col("air_temperature_k") - lit(273.15), 2)
    )

    df = df.withColumn(
        "process_temperature_c",
        round(col("process_temperature_k") - lit(273.15), 2)
    )

    # 8. Temperature Difference
    df = df.withColumn(
        "temperature_difference_c",
        round(
            col("process_temperature_c") -
            col("air_temperature_c"), 2
        )
    )

    # 9. Failure Category
    df = df.withColumn(
        "failure_category",
        when(col("tool_wear_failure") == 1, "Tool Wear")
        .when(col("heat_dissipation_failure") == 1, "Heat Dissipation")
        .when(col("power_failure") == 1, "Power Failure")
        .when(col("overstrain_failure") == 1, "Overstrain")
        .when(col("random_failure") == 1, "Random Failure")
        .when(col("machine_failure") == 1, "Other/Unclassified Failure")
        .otherwise("No Failure")
    )

    # 10. Save Silver Data
    (
        df.write
        .mode("overwrite")
        .parquet(silver_path)
    )

    print("\nSilver Layer Created Successfully!")
    print("Silver Records:", df.count())

    df.printSchema()
    df.show(10, truncate=False)

except Exception as e:
    print("\nSilver ETL Failed:", str(e))
    raise

finally:
    spark.stop()
