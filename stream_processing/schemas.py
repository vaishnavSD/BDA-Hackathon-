
from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, DoubleType, IntegerType
)

machine_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("machine_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("vibration", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("rpm", IntegerType(), True),
    StructField("power_consumption", DoubleType(), True)
])
