from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, DoubleType, IntegerType
)

machine_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("machine_id", StringType(), True),
    StructField("plant_id", StringType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("vibration_mm_s", DoubleType(), True),
    StructField("rpm", IntegerType(), True),
    StructField("current_a", DoubleType(), True),
    StructField("pressure_bar", DoubleType(), True),
    StructField("health", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("event_time", TimestampType(), True)
])