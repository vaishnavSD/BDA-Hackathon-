"""Checkpointed Kafka-to-Spark streaming for FactoryPulse."""
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    broadcast,
    col,
    concat_ws,
    current_timestamp,
    from_json,
    length,
    lit,
    to_timestamp,
    trim,
    when,
    window,
    count,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.storagelevel import StorageLevel

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
DATA = os.getenv("FACTORYPULSE_DATA", "/opt/factorypulse/data")
CHECKPOINT_BASE_PATH = os.getenv("CHECKPOINT_BASE_PATH", DATA + "/checkpoints")
CHECKPOINT_NAMESPACE = os.getenv("SPARK_CHECKPOINT_NAMESPACE", "").strip("/")
CHECKPOINT = (
    os.path.join(CHECKPOINT_BASE_PATH, CHECKPOINT_NAMESPACE)
    if CHECKPOINT_NAMESPACE
    else CHECKPOINT_BASE_PATH
)
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "machine-dlq")
MODEL_PATH = os.getenv(
    "MODEL_ARTIFACT_PATH",
    "/opt/factorypulse/ml_models/artifacts/factorypulse_logistic_v1.joblib",
)
MAX_OFFSETS = os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "12000")
STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
PARQUET_WRITE_PARTITIONS = max(1, int(os.getenv("PARQUET_WRITE_PARTITIONS", "1")))
TRIGGER_INTERVAL = os.getenv("SPARK_TRIGGER_INTERVAL", "2 seconds")
LOG = logging.getLogger("factorypulse.streaming")


def _common_fields():
    return [
        StructField("schema_version", StringType()),
        StructField("event_id", StringType()),
        StructField("event_time", StringType()),
        StructField("sent_at", StringType()),
        StructField("timestamp", StringType()),
        StructField("machine_id", StringType()),
        StructField("plant_id", StringType()),
        StructField("load_test_run_id", StringType()),
        StructField("load_test_index", IntegerType()),
    ]


telemetry_schema = StructType(
    _common_fields()
    + [
        StructField("temperature_c", DoubleType()),
        StructField("vibration_mm_s", DoubleType()),
        StructField("rpm", IntegerType()),
        StructField("current_a", DoubleType()),
        StructField("pressure_bar", DoubleType()),
        StructField("health", DoubleType()),
        StructField("status", StringType()),
    ]
)
production_schema = StructType(
    _common_fields()
    + [
        StructField("event", StringType()),
        StructField("quantity", IntegerType()),
        StructField("operator_id", StringType()),
    ]
)


def source(spark, topic, schema):
    """Read each Kafka topic once and retain malformed records for the DLQ."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
    )
    parsed = raw.select(
        col("topic").alias("_topic"),
        col("key").cast("string").alias("_kafka_key"),
        col("value").cast("string").alias("_raw_value"),
        col("timestamp").alias("_kafka_timestamp"),
        col("partition").alias("_kafka_partition"),
        col("offset").alias("_kafka_offset"),
        from_json(col("value").cast("string"), schema).alias("_parsed"),
    )
    for field in schema.fieldNames():
        parsed = parsed.withColumn(field, col(f"_parsed.{field}"))
    parsed = parsed.drop("_parsed")
    parsed = (
        parsed.withColumn("_event_time_valid", to_timestamp("event_time").isNotNull())
        .withColumn(
            "_event_id_valid",
            col("event_id").isNotNull() & (length(trim("event_id")) > 0),
        )
        .withColumn(
            "event_time",
            coalesce_timestamp("event_time", "_kafka_timestamp"),
        )
        .withColumn("sent_at", to_timestamp("sent_at"))
        .withColumn("ingested_at", current_timestamp())
        .withColumn(
            "event_id",
            when(col("_event_id_valid"), col("event_id")).otherwise(
                concat_ws(
                    ":",
                    col("_topic"),
                    col("_kafka_partition").cast("string"),
                    col("_kafka_offset").cast("string"),
                )
            ),
        )
    )
    return parsed.withWatermark("event_time", "5 minutes").dropDuplicatesWithinWatermark(
        ["event_id"]
    )


def coalesce_timestamp(value_column, fallback_column):
    """Use Kafka's timestamp only to retain unparseable records for DLQ routing."""
    from pyspark.sql.functions import coalesce

    return coalesce(to_timestamp(value_column), col(fallback_column))


def _validation_reason(kind):
    reason = when(~col("_event_time_valid"), lit("Missing or invalid event_time"))
    reason = reason.when(
        ~col("_event_id_valid"),
        lit("Missing event_id"),
    )
    reason = reason.when(
        col("machine_id").isNull() | (length(trim("machine_id")) == 0),
        lit("Missing machine_id"),
    )
    reason = reason.when(
        col("plant_id").isNull() | (length(trim("plant_id")) == 0),
        lit("Missing plant_id"),
    )
    if kind == "telemetry":
        numeric_checks = (
            col("temperature_c").between(-20, 200)
            & col("vibration_mm_s").between(0, 50)
            & col("rpm").between(0, 5000)
            & col("current_a").between(0, 100)
            & col("pressure_bar").between(0, 50)
            & col("health").between(0, 100)
            & col("status").isNotNull()
        )
        reason = reason.when(
            ~numeric_checks,
            lit("Missing or out-of-range telemetry field"),
        )
    else:
        reason = reason.when(
            col("quantity").isNull() | (col("quantity") < 0),
            lit("Missing or negative production quantity"),
        )
    return reason.when(
        col("reference_plant_id").isNull(),
        lit("Machine reference not found in PostgreSQL registry"),
    )


def _jsonable(row):
    return {
        key: value.isoformat() if hasattr(value, "isoformat") else value
        for key, value in row.items()
    }


def _batch_id_label(batch_id):
    return f"{CHECKPOINT_NAMESPACE}_{batch_id}" if CHECKPOINT_NAMESPACE else batch_id


def publish_dlq(invalid, kind, batch_id):
    """Persist invalid records and publish their original payload to Kafka."""
    payload = invalid.withColumnRenamed("_dlq_reason", "dlq_reason")
    (
        payload.selectExpr(
            "CAST(coalesce(machine_id, _kafka_key, 'UNKNOWN') AS STRING) AS key",
            "to_json(struct(*)) AS value",
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", DLQ_TOPIC)
        .save()
    )
    (
        payload.write.mode("overwrite").parquet(
            f"{DATA}/dlq/{kind}/batch_id={_batch_id_label(batch_id)}"
        )
    )


def _redis_sink(rows, kind, invalid_rows):
    import redis

    script = """
    local records = cjson.decode(ARGV[1])
    local processed = 0
    local errors = 0
    local has_latency = false
    local function present(value)
      return value ~= nil and value ~= cjson.null
    end
    for _, record in ipairs(records) do
      local event = record.event
      local marker = 'factorypulse:processed:' .. record.kind .. ':' .. record.event_id
      if redis.call('SET', marker, '1', 'NX', 'EX', 604800) then
        if record.invalid then
          errors = errors + 1
          redis.call('INCRBY', 'factorypulse:metrics:dlq_total', 1)
          if present(event.load_test_run_id) then
            redis.call('INCRBY', 'factorypulse:loadtest:' .. event.load_test_run_id .. ':errors', 1)
          end
        else
          processed = processed + 1
          local payload = cjson.encode(event)
          redis.call('SET', 'factorypulse:' .. record.kind .. ':latest:' .. event.machine_id, payload, 'EX', 86400)
          redis.call('PUBLISH', 'factorypulse:live', cjson.encode({type=record.kind, data=event}))
          redis.call('INCRBY', 'factorypulse:metrics:hot_writes_total', 1)
          if present(event.load_test_run_id) then
            redis.call('INCRBY', 'factorypulse:loadtest:' .. event.load_test_run_id .. ':processed', 1)
            local load_index = tonumber(event.load_test_index)
            if load_index and load_index % 100 == 0 then
              if present(record.e2e_latency_ms) then
                redis.call('LPUSH', 'factorypulse:loadtest:' .. event.load_test_run_id .. ':e2e_latency_ms', record.e2e_latency_ms)
              end
              if present(record.ai_latency_ms) then
                redis.call('LPUSH', 'factorypulse:loadtest:' .. event.load_test_run_id .. ':ai_latency_ms', record.ai_latency_ms)
              end
            end
          end
          if present(record.e2e_latency_ms) then
            redis.call('LPUSH', 'factorypulse:metrics:e2e_latency_ms', record.e2e_latency_ms)
            has_latency = true
          end
          if present(record.alert) then
            local alert = cjson.encode(record.alert)
            redis.call('LPUSH', 'factorypulse:alerts', alert)
            redis.call('LTRIM', 'factorypulse:alerts', 0, 499)
            redis.call('PUBLISH', 'factorypulse:live', cjson.encode({type='alert', data=record.alert}))
          end
          if present(record.prediction) then
            redis.call('LPUSH', 'factorypulse:predictions', cjson.encode(record.prediction))
            redis.call('LTRIM', 'factorypulse:predictions', 0, 999)
            redis.call('PUBLISH', 'factorypulse:live', cjson.encode({type='prediction', data=record.prediction}))
          end
          if record.kind == 'production' then
            redis.call('HINCRBY', 'factorypulse:production:counts:' .. event.plant_id, event.event or 'UNKNOWN', 1)
          end
        end
      end
    end
    if processed > 0 then
      redis.call('INCRBY', 'factorypulse:metrics:stream_processed_total', processed)
    end
    if has_latency then
      redis.call('LTRIM', 'factorypulse:metrics:e2e_latency_ms', 0, 9999)
    end
    return {processed, errors}
    """
    records = []
    now = datetime.now(timezone.utc)
    for row in rows:
        item = _jsonable(row)
        for key in list(item):
            if key.startswith("_"):
                item.pop(key)
        event_id = item.get("event_id")
        if not event_id:
            continue
        latency = None
        sent_at = row.get("sent_at")
        if sent_at is not None:
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=timezone.utc)
            latency = round(max(0, (now - sent_at).total_seconds() * 1000), 2)
        records.append({
            "event": item,
            "event_id": event_id,
            "kind": kind,
            "invalid": False,
            "e2e_latency_ms": latency,
            "ai_latency_ms": item.get("ai_inference_ms"),
            "alert": item.pop("alert", None),
            "prediction": item.pop("prediction", None),
        })
    for row in invalid_rows:
        item = _jsonable(row)
        event_id = item.get("event_id") or (
            f"{item.get('_topic')}:{item.get('_kafka_partition')}:{item.get('_kafka_offset')}"
        )
        records.append({
            "event": item,
            "event_id": event_id,
            "kind": kind,
            "invalid": True,
        })

    if not records:
        return
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=30,
    )
    try:
        run_script = client.register_script(script)
        for offset in range(0, len(records), 500):
            run_script(args=[json.dumps(records[offset:offset + 500])])
    finally:
        client.close()


def persist_batch(df, batch_id, kind, model=None):
    from postgres_sink import (
        ensure_prediction_table,
        ensure_telemetry_table,
        load_machine_reference,
        upsert_predictions,
        upsert_telemetry,
    )

    batch_started = time.perf_counter()
    LOG.info("Starting micro-batch kind=%s batch_id=%s", kind, batch_id)
    reference = load_machine_reference()
    if not reference:
        raise RuntimeError(
            "PostgreSQL machine registry is empty; run backend migrations and seed first."
        )
    reference_df = df.sparkSession.createDataFrame(
        [(machine_id, plant_id) for machine_id, plant_id in reference.items()],
        ["machine_id", "reference_plant_id"],
    )
    classified = (
        df.join(broadcast(reference_df), "machine_id", "left")
        .withColumn("_dlq_reason", _validation_reason(kind))
        .withColumn(
            "plant_id",
            when(col("_dlq_reason").isNull(), col("reference_plant_id")).otherwise(
                col("plant_id")
            ),
        )
    ).persist(StorageLevel.MEMORY_AND_DISK)
    invalid = classified.filter(col("_dlq_reason").isNotNull())
    valid = classified.filter(col("_dlq_reason").isNull()).drop(
        "_dlq_reason", "reference_plant_id"
    )
    try:
        classification_started = time.perf_counter()
        invalid_rows = [row.asDict(recursive=True) for row in invalid.collect()]
        LOG.info(
            "Classified micro-batch kind=%s batch_id=%s invalid_rows=%s "
            "elapsed_seconds=%.3f",
            kind,
            batch_id,
            len(invalid_rows),
            time.perf_counter() - classification_started,
        )
        if invalid_rows:
            publish_dlq(invalid, kind, batch_id)

        bronze_started = time.perf_counter()
        valid.coalesce(PARQUET_WRITE_PARTITIONS).write.mode("overwrite").partitionBy(
            "plant_id"
        ).parquet(
            f"{DATA}/bronze/{kind}/batch_id={_batch_id_label(batch_id)}"
        )
        LOG.info(
            "Wrote Bronze micro-batch kind=%s batch_id=%s elapsed_seconds=%.3f",
            kind,
            batch_id,
            time.perf_counter() - bronze_started,
        )
        rows = [row.asDict(recursive=True) for row in valid.collect()]
        LOG.info(
            "Validated micro-batch kind=%s batch_id=%s valid_rows=%s invalid_rows=%s",
            kind,
            batch_id,
            len(rows),
            len(invalid_rows),
        )
        predictions = []
        if kind == "telemetry":
            model_predictions = []
            if model is not None:
                from ml_models.inference import score_events

                inference_started = time.perf_counter()
                model_predictions = score_events(model, rows)
                LOG.info(
                    "Scored model batch_id=%s rows=%s elapsed_seconds=%.3f",
                    batch_id,
                    len(model_predictions),
                    time.perf_counter() - inference_started,
                )

            ensure_telemetry_table()
            upsert_telemetry(rows)
            LOG.info(
                "Wrote PostgreSQL telemetry kind=%s batch_id=%s rows=%s",
                kind,
                batch_id,
                len(rows),
            )
            for index, row in enumerate(rows):
                prediction = model_predictions[index] if model_predictions else None
                anomaly_reasons = []
                if row.get("temperature_c") is not None and row["temperature_c"] > 90:
                    anomaly_reasons.append("high temperature")
                if row.get("vibration_mm_s") is not None and row["vibration_mm_s"] > 8:
                    anomaly_reasons.append("high vibration")
                if row.get("pressure_bar") is not None and row["pressure_bar"] < 2:
                    anomaly_reasons.append("low pressure")
                if row.get("health") is not None and row["health"] < 50:
                    anomaly_reasons.append("low health")
                if row.get("status") == "FAULT":
                    anomaly_reasons.append("machine fault")
                if prediction is not None:
                    row["ai_inference_ms"] = prediction["inference_ms"]
                    row["prediction"] = prediction
                    predictions.append(prediction)
                    if prediction["risk_level"] == "HIGH":
                        anomaly_reasons.append("high predicted failure risk")
                if anomaly_reasons:
                    row["alert"] = {
                        "event_id": row["event_id"],
                        "machine_id": row["machine_id"],
                        "plant_id": row["plant_id"],
                        "event_time": row["event_time"].isoformat(),
                        "severity": (
                            "CRITICAL"
                            if row.get("status") == "FAULT"
                            or (row.get("health") is not None and row["health"] < 50)
                            else "HIGH"
                        ),
                        "message": "Anomaly detected: " + ", ".join(anomaly_reasons),
                        "risk_score": prediction["risk_score"] if prediction else None,
                    }
            if predictions:
                ensure_prediction_table()
                upsert_predictions(predictions)
                LOG.info(
                    "Wrote PostgreSQL predictions batch_id=%s rows=%s",
                    batch_id,
                    len(predictions),
                )
        _redis_sink(rows, kind, invalid_rows)
        LOG.info("Wrote Redis side effects kind=%s batch_id=%s", kind, batch_id)

        if kind == "production" and rows:
            valid.groupBy(
                "plant_id", window("event_time", "1 minute"), "event"
            ).agg(count("*").alias("event_count")).coalesce(
                PARQUET_WRITE_PARTITIONS
            ).write.mode("overwrite").parquet(
                f"{DATA}/silver/production_windows/batch_id={_batch_id_label(batch_id)}"
            )
        LOG.info(
            "Completed micro-batch kind=%s batch_id=%s valid_rows=%s invalid_rows=%s "
            "elapsed_seconds=%.3f",
            kind,
            batch_id,
            len(rows),
            len(invalid_rows),
            time.perf_counter() - batch_started,
        )
    finally:
        classified.unpersist()


def _load_model():
    if not Path(MODEL_PATH).is_file():
        LOG.warning(
            "Predictive model is not available at %s; live scoring is disabled. "
            "Train it with ml_models/train_model.py.",
            MODEL_PATH,
        )
        return None
    from ml_models.inference import load_model

    return load_model(MODEL_PATH)


def main():
    project_root = str(Path(__file__).resolve().parents[1])
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
    logging.basicConfig(level=logging.INFO)
    spark = (
        SparkSession.builder.appName("FactoryPulseUnifiedStreaming")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    model = _load_model()
    telemetry_query = (
        source(spark, "machine-telemetry", telemetry_schema)
        .writeStream.foreachBatch(
            lambda batch, batch_id: persist_batch(batch, batch_id, "telemetry", model)
        )
        .option("checkpointLocation", CHECKPOINT + "/telemetry")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    production_query = (
        source(spark, "production-events", production_schema)
        .writeStream.foreachBatch(
            lambda batch, batch_id: persist_batch(batch, batch_id, "production", model)
        )
        .option("checkpointLocation", CHECKPOINT + "/production")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    LOG.info(
        "Started one checkpointed Kafka query per topic: %s, %s",
        telemetry_query.id,
        production_query.id,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
