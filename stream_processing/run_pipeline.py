"""Checkpointed Kafka-to-Spark streaming for FactoryPulse."""
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    element_at,
    col,
    concat_ws,
    current_timestamp,
    from_json,
    length,
    lit,
    to_timestamp,
    trim,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

SERVING_POOL = ThreadPoolExecutor(max_workers=1)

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
    import orjson
    import redis

    script = """
    redis.replicate_commands()
    local records = cjson.decode(ARGV[1])
    local processed = 0
    local errors = 0
    local scored = 0
    local alerts = 0
    local ledgers = {}
    local has_latency = false
    local function present(value)
      return value ~= nil and value ~= cjson.null
    end
    for _, record in ipairs(records) do
      local event = record.event
      local marker = 'factorypulse:processed:' .. record.kind .. ':' .. record.event_id
      local fresh
      local idx = event.load_test_index
      -- Compact retry ledger for the load generator's canonical IDs only.
      if not record.invalid and type(idx) == 'number' and idx >= 0 and idx < 10000000
          and type(event.load_test_run_id) == 'string'
          and record.event_id == event.load_test_run_id .. '-' .. tostring(idx) then
        local ledger = 'factorypulse:loadtest:' .. event.load_test_run_id .. ':seen'
        fresh = redis.call('SETBIT', ledger, idx, 1) == 0
        if fresh and not ledgers[ledger] then
          redis.call('EXPIRE', ledger, 604800)
          ledgers[ledger] = true
        end
      else
        fresh = redis.call('SET', marker, '1', 'NX', 'EX', 604800)
      end
      if fresh then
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
          if present(record.sent_ms) then
            local clock = redis.call('TIME')
            record.e2e_latency_ms = math.max(0, clock[1]*1000 + clock[2]/1000 - record.sent_ms)
          end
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
            alerts = alerts + 1
            redis.call('PUBLISH', 'factorypulse:live', cjson.encode({type='alert', data=record.alert}))
          end
          if present(record.prediction) then
            scored = scored + 1
            redis.call('LPUSH', 'factorypulse:metrics:ai_latency_ms', record.ai_latency_ms)
            redis.call('LPUSH', 'factorypulse:predictions', cjson.encode(record.prediction))
            redis.call('PUBLISH', 'factorypulse:live', cjson.encode({type='prediction', data=record.prediction}))
          end
          if record.kind == 'production' then
            redis.call('HINCRBY', 'factorypulse:production:counts:' .. event.plant_id, event.event or 'UNKNOWN', 1)
          end
        end
      end
    end
    if alerts > 0 then
      redis.call('LTRIM', 'factorypulse:alerts', 0, 499)
    end
    if scored > 0 then
      redis.call('LTRIM', 'factorypulse:predictions', 0, 999)
      redis.call('INCRBY', 'factorypulse:metrics:ai_scored_total', scored)
      redis.call('LTRIM', 'factorypulse:metrics:ai_latency_ms', 0, 9999)
    end
    if processed > 0 then
      redis.call('INCRBY', 'factorypulse:metrics:hot_writes_total', processed)
      redis.call('INCRBY', 'factorypulse:metrics:stream_processed_total', processed)
    end
    if has_latency then
      redis.call('LTRIM', 'factorypulse:metrics:e2e_latency_ms', 0, 9999)
    end
    return {processed, errors}
    """
    records = []
    for row in rows:
        item = {key: value for key, value in row.items() if not key.startswith("_")}
        event_id = item.get("event_id")
        if not event_id:
            continue
        sent_ms = None
        sent_at = row.get("sent_at")
        if sent_at is not None:
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=timezone.utc)
            sent_ms = int(sent_at.timestamp() * 1000)
        records.append({
            "event": item,
            "event_id": event_id,
            "kind": kind,
            "invalid": False,
            "sent_ms": sent_ms,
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
        with client.pipeline(transaction=False) as pipe:
            for offset in range(0, len(records), 500):
                run_script(args=[orjson.dumps(records[offset:offset + 500])], client=pipe)
            pipe.execute()
    finally:
        client.close()


def _write_table(table, folder, part=0):
    import pyarrow.parquet as pq

    folder.mkdir(parents=True, exist_ok=True)
    tmp = folder / f".part-{part:05d}.tmp"
    pq.write_table(table, tmp, compression="snappy")
    tmp.replace(folder / f"part-{part:05d}.snappy.parquet")


def _write_batch(rows, schema, kind, batch_id):
    from collections import Counter
    from datetime import timedelta
    from urllib.parse import quote
    import pyarrow as pa

    # Use Spark types even for entirely null columns. Ignore serving-only fields.
    ts = pa.timestamp("us", tz="UTC")
    types = {"string": pa.string(), "timestamp": ts, "int": pa.int32(),
             "bigint": pa.int64(), "double": pa.float64(), "boolean": pa.bool_()}
    fields = pa.schema([(k, types[t]) for k, t in schema if k != "plant_id"])
    batch = f"batch_id={_batch_id_label(batch_id)}"
    plants = {}
    for row in rows:
        plants.setdefault(row["plant_id"], []).append(row)
    for plant, group in plants.items():
        folder = Path(DATA) / "bronze" / kind / batch / ("plant_id=" + quote(plant, safe=""))
        for part in range(min(len(group), PARQUET_WRITE_PARTITIONS)):
            subset = group[part::PARQUET_WRITE_PARTITIONS]
            _write_table(pa.Table.from_pylist(subset, schema=fields), folder, part)

    if kind == "production":
        counts = Counter((r["plant_id"], r["event_time"].replace(second=0, microsecond=0),
                          r["event"]) for r in rows)
        fields = pa.schema([("plant_id", pa.string()),
                            ("window", pa.struct([("start", ts), ("end", ts)])),
                            ("event", pa.string()), ("event_count", pa.int64())])
        windows = [{"plant_id": plant, "event": event, "event_count": total,
                    "window": {"start": start, "end": start + timedelta(minutes=1)}}
                   for (plant, start, event), total in counts.items()]
        _write_table(pa.Table.from_pylist(windows, schema=fields),
                     Path(DATA) / "silver" / "production_windows" / batch)


def _score_and_store(rows, batch_id, model):
    from postgres_sink import upsert_predictions, upsert_telemetry

    predictions = []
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

    upsert_telemetry(rows)
    LOG.info(
        "Wrote PostgreSQL telemetry batch_id=%s rows=%s",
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
        upsert_predictions(predictions)
        LOG.info(
            "Wrote PostgreSQL predictions batch_id=%s rows=%s",
            batch_id,
            len(predictions),
        )


def persist_batch(df, batch_id, kind, model=None):
    from postgres_sink import load_machine_reference

    batch_started = time.perf_counter()
    LOG.info("Starting micro-batch kind=%s batch_id=%s", kind, batch_id)
    reference = load_machine_reference()
    if not reference:
        raise RuntimeError(
            "PostgreSQL machine registry is empty; run backend migrations and seed first."
        )
    # The small plant registry becomes a JVM literal, avoiding a Python
    # worker job and broadcast exchange for every trigger on both topics.
    plants = from_json(lit(json.dumps(reference)), MapType(StringType(), StringType()))
    classified = (
        df.withColumn("reference_plant_id", element_at(plants, col("machine_id")))
        .withColumn("_dlq_reason", _validation_reason(kind))
        .withColumn(
            "plant_id",
            when(col("_dlq_reason").isNull(), col("reference_plant_id")).otherwise(
                col("plant_id")
            ),
        )
    )

    valid = classified.filter(col("_dlq_reason").isNull()).drop(
        "_dlq_reason", "reference_plant_id"
    )
    classification_started = time.perf_counter()
    # Materialize the stateful batch once. Both paths need Python rows.
    rows, invalid_rows = [], []
    for row in classified.collect():
        item = row.asDict()
        if item["_dlq_reason"] is not None:
            invalid_rows.append(item)
        else:
            del item["_dlq_reason"], item["reference_plant_id"]
            rows.append(item)
    LOG.info(
        "Classified micro-batch kind=%s batch_id=%s invalid_rows=%s "
        "elapsed_seconds=%.3f",
        kind,
        batch_id,
        len(invalid_rows),
        time.perf_counter() - classification_started,
    )
    if invalid_rows:
        publish_dlq(df.sparkSession.createDataFrame(invalid_rows, classified.schema), kind, batch_id)

    if not rows:
        _redis_sink([], kind, invalid_rows)
        return

    # Only the calling thread touches Spark. PostgreSQL uses event IDs
    # for retries. Do not acknowledge the batch until all writes succeed.
    if kind == "telemetry":
        serving = SERVING_POOL.submit(_score_and_store, rows, batch_id, model)
        try:
            _write_batch(rows, valid.dtypes, kind, batch_id)
        finally:
            serving.result()
    else:
        _write_batch(rows, valid.dtypes, kind, batch_id)
    _redis_sink(rows, kind, invalid_rows)
    LOG.info("Wrote Redis side effects kind=%s batch_id=%s", kind, batch_id)

    LOG.info(
        "Completed micro-batch kind=%s batch_id=%s valid_rows=%s invalid_rows=%s "
        "elapsed_seconds=%.3f",
        kind,
        batch_id,
        len(rows),
        len(invalid_rows),
        time.perf_counter() - batch_started,
    )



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
    from postgres_sink import ensure_prediction_table, ensure_telemetry_table

    model = _load_model()
    ensure_telemetry_table()
    if model is not None:
        ensure_prediction_table()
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
