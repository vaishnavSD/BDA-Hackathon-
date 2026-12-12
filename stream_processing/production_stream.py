from pyspark.sql.functions import col, window, count

def calculate_production_metrics(production_stream):

    metrics = production_stream \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(
            "machine_id",
            window("event_time", "1 minute"),
            "event"
        ) \
        .agg(
            count("*").alias("total_events")
        )

    return metrics