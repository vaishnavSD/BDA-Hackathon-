
from pyspark.sql.functions import (
    window, avg, max, min, count
)

def calculate_production_metrics(machine_stream):

    metrics = machine_stream \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(
            "machine_id",
            window("event_time", "1 minute")
        ) \
        .agg(
            avg("temperature").alias("avg_temperature"),
            avg("vibration").alias("avg_vibration"),
            max("temperature").alias("max_temperature"),
            min("temperature").alias("min_temperature"),
            count("*").alias("total_events")
        )

    return metrics
