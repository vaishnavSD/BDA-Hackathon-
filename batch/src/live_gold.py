"""Curate streaming Bronze data into Silver/Gold Parquet and PostgreSQL."""
import os
import json
from contextlib import closing
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_batch
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, date_trunc, max as spark_max, sum as spark_sum, when


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = Path(os.getenv("FACTORYPULSE_DATA", str(PROJECT_ROOT / "data")))


def _read_bronze(spark, name):
    path = DATA_ROOT / "bronze" / name
    if not path.is_dir() or not list(path.glob("batch_id=*")):
        raise FileNotFoundError(f"No streaming Bronze batches found: {path}")
    return (
        spark.read.option("basePath", str(path))
        .parquet(str(path / "batch_id=*"))
    )


def _connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "factorypulse"),
        user=os.getenv("POSTGRES_USER", "factorypulse"),
        password=os.getenv("POSTGRES_PASSWORD", "factorypulse_local_only"),
        connect_timeout=5,
    )


def _upsert_analytics(telemetry_rows, production_rows):
    with closing(_connection()) as connection:
        with connection:
            with connection.cursor() as cursor:
                execute_batch(
                    cursor,
                    """
                INSERT INTO factorypulse_telemetry_hourly (
                    plant_id, window_start, telemetry_events, fault_events,
                    avg_temperature_c, max_temperature_c, avg_vibration_mm_s,
                    avg_health
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (plant_id, window_start) DO UPDATE SET
                    telemetry_events = EXCLUDED.telemetry_events,
                    fault_events = EXCLUDED.fault_events,
                    avg_temperature_c = EXCLUDED.avg_temperature_c,
                    max_temperature_c = EXCLUDED.max_temperature_c,
                    avg_vibration_mm_s = EXCLUDED.avg_vibration_mm_s,
                    avg_health = EXCLUDED.avg_health
                    """,
                    telemetry_rows,
                    page_size=500,
                )
                execute_batch(
                    cursor,
                    """
                INSERT INTO factorypulse_production_hourly (
                    plant_id, window_start, event_count, total_quantity,
                    rejected_quantity
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (plant_id, window_start) DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    total_quantity = EXCLUDED.total_quantity,
                    rejected_quantity = EXCLUDED.rejected_quantity
                    """,
                    production_rows,
                    page_size=500,
                )


def main():
    spark = (
        SparkSession.builder.appName("FactoryPulse_Live_Gold")
        .master(os.getenv("BATCH_SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", os.getenv("BATCH_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        telemetry_bronze = _read_bronze(spark, "telemetry")
        production_bronze = _read_bronze(spark, "production")
        telemetry_bronze_count = telemetry_bronze.count()
        production_bronze_count = production_bronze.count()
        telemetry_duplicate_count = (
            telemetry_bronze_count
            - telemetry_bronze.select("event_id").distinct().count()
        )
        production_duplicate_count = (
            production_bronze_count
            - production_bronze.select("event_id").distinct().count()
        )
        telemetry = (
            telemetry_bronze
            .dropDuplicates(["event_id"])
            .filter(
                col("event_id").isNotNull()
                & col("machine_id").isNotNull()
                & col("plant_id").isNotNull()
                & col("event_time").isNotNull()
                & col("temperature_c").between(-20, 200)
                & col("vibration_mm_s").between(0, 50)
                & col("rpm").between(0, 5000)
                & col("health").between(0, 100)
            )
            .withColumn("window_start", date_trunc("hour", col("event_time")))
        )
        production = (
            production_bronze
            .dropDuplicates(["event_id"])
            .filter(
                col("event_id").isNotNull()
                & col("plant_id").isNotNull()
                & col("event_time").isNotNull()
                & col("quantity").isNotNull()
                & (col("quantity") >= 0)
            )
            .withColumn("window_start", date_trunc("hour", col("event_time")))
        )
        if telemetry.limit(1).count() == 0:
            raise ValueError("Streaming telemetry Silver input is empty.")
        if production.limit(1).count() == 0:
            raise ValueError("Streaming production Silver input is empty.")
        telemetry_silver_count = telemetry.count()
        production_silver_count = production.count()
        if telemetry_silver_count + telemetry_duplicate_count < telemetry_bronze_count:
            raise ValueError("Telemetry Bronze contains invalid records rejected by Silver.")
        if production_silver_count + production_duplicate_count < production_bronze_count:
            raise ValueError("Production Bronze contains invalid records rejected by Silver.")

        telemetry_path = DATA_ROOT / "silver" / "telemetry"
        production_path = DATA_ROOT / "silver" / "production"
        telemetry.write.mode("overwrite").parquet(str(telemetry_path))
        production.write.mode("overwrite").parquet(str(production_path))

        telemetry_gold = (
            telemetry.groupBy("plant_id", "window_start")
            .agg(
                count("*").alias("telemetry_events"),
                spark_sum(when(col("status") == "FAULT", 1).otherwise(0)).alias("fault_events"),
                avg("temperature_c").alias("avg_temperature_c"),
                spark_max("temperature_c").alias("max_temperature_c"),
                avg("vibration_mm_s").alias("avg_vibration_mm_s"),
                avg("health").alias("avg_health"),
            )
        )
        production_gold = (
            production.groupBy("plant_id", "window_start")
            .agg(
                count("*").alias("event_count"),
                spark_sum("quantity").alias("total_quantity"),
                spark_sum(
                    when(col("event") == "REJECTION", col("quantity")).otherwise(0)
                ).alias("rejected_quantity"),
            )
        )
        telemetry_gold_path = DATA_ROOT / "gold" / "telemetry_hourly"
        production_gold_path = DATA_ROOT / "gold" / "production_hourly"
        telemetry_gold.write.mode("overwrite").parquet(str(telemetry_gold_path))
        production_gold.write.mode("overwrite").parquet(str(production_gold_path))

        telemetry_rows = [
            (
                row["plant_id"],
                row["window_start"],
                row["telemetry_events"],
                row["fault_events"],
                row["avg_temperature_c"],
                row["max_temperature_c"],
                row["avg_vibration_mm_s"],
                row["avg_health"],
            )
            for row in telemetry_gold.collect()
        ]
        production_rows = [
            (
                row["plant_id"],
                row["window_start"],
                row["event_count"],
                row["total_quantity"],
                row["rejected_quantity"],
            )
            for row in production_gold.collect()
        ]
        _upsert_analytics(telemetry_rows, production_rows)
        print(json.dumps({
            "quality_status": "PASS",
            "telemetry_bronze_rows": telemetry_bronze_count,
            "telemetry_duplicates_removed": telemetry_duplicate_count,
            "telemetry_silver_rows": telemetry_silver_count,
            "production_bronze_rows": production_bronze_count,
            "production_duplicates_removed": production_duplicate_count,
            "production_silver_rows": production_silver_count,
            "telemetry_gold_rows": len(telemetry_rows),
            "production_gold_rows": len(production_rows),
        }, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
