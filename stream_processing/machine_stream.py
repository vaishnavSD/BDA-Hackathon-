
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from schemas import machine_schema
from checkpoint_config import MACHINE_STREAM_CHECKPOINT

KAFKA_SERVER = "kafka:9092"
KAFKA_TOPIC = "machine-telemetry"

spark = SparkSession.builder \
    .appName("FactoryPulseMachineStream") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read sensor events from Kafka
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Convert Kafka JSON messages into structured columns
machine_stream = kafka_stream.select(
    from_json(
        col("value").cast("string"),
        machine_schema
    ).alias("data")
).select("data.*")

# Remove invalid records
valid_stream = machine_stream.filter(
    col("event_id").isNotNull() &
    col("machine_id").isNotNull() &
    col("event_time").isNotNull() &
    col("temperature_c").isNotNull() &
    col("vibration_mm_s").isNotNull()
)


# Display incoming sensor events
query = valid_stream.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("checkpointLocation", MACHINE_STREAM_CHECKPOINT) \
    .start()

query.awaitTermination()


