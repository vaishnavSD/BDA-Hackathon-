"""Spark Structured Streaming: validate, deduplicate, watermark, persist and publish live state."""
import json, os
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp, window, count, lit, to_json, struct, coalesce, broadcast
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

KAFKA=os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:9092")
DATA=os.getenv("FACTORYPULSE_DATA","/opt/factorypulse/data")
CHECKPOINT=os.getenv("CHECKPOINT_BASE_PATH",DATA+"/checkpoints")
REDIS_HOST=os.getenv("REDIS_HOST","redis")
REDIS_PORT=int(os.getenv("REDIS_PORT","6379"))
DLQ_TOPIC=os.getenv("KAFKA_DLQ_TOPIC","machine-dlq")
telemetry_schema=StructType([StructField("schema_version",StringType()),StructField("event_id",StringType()),StructField("event_time",StringType()),StructField("sent_at",StringType()),StructField("timestamp",StringType()),StructField("machine_id",StringType()),StructField("plant_id",StringType()),StructField("temperature_c",DoubleType()),StructField("vibration_mm_s",DoubleType()),StructField("rpm",IntegerType()),StructField("current_a",DoubleType()),StructField("pressure_bar",DoubleType()),StructField("health",DoubleType()),StructField("status",StringType())])
production_schema=StructType([StructField("schema_version",StringType()),StructField("event_id",StringType()),StructField("event_time",StringType()),StructField("sent_at",StringType()),StructField("timestamp",StringType()),StructField("machine_id",StringType()),StructField("plant_id",StringType()),StructField("event",StringType()),StructField("quantity",IntegerType()),StructField("operator_id",StringType())])

def source(spark,topic,schema):
    raw=(spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers",KAFKA)
        .option("subscribe",topic)
        .option("startingOffsets","earliest")
        .option("failOnDataLoss","false")
        .option("maxOffsetsPerTrigger",os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER","4000"))
        .load())
    parsed=raw.select(from_json(col("value").cast("string"),schema).alias("v")).select("v.*")
    ts=col("event_time") if "event_time" in parsed.columns else col("timestamp")
    return parsed.withColumn("event_time",to_timestamp(ts)).withColumn("sent_at",to_timestamp("sent_at")).withColumn("ingested_at",current_timestamp()).filter(col("event_id").isNotNull() & col("machine_id").isNotNull() & col("plant_id").isNotNull() & col("event_time").isNotNull())

def publish_dlq(df, checkpoint_suffix):
    if df.rdd.isEmpty():
        return
    payload = df.withColumn("dlq_reason", lit("Machine reference not found in PostgreSQL registry"))
    (payload.selectExpr("CAST(machine_id AS STRING) AS key", "to_json(struct(*)) AS value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", DLQ_TOPIC)
        .save())


def persist_batch(df,batch_id,kind):
    if df.rdd.isEmpty():
        return
    # PostgreSQL is the authoritative machine/plant registry. Events with
    # unknown machine IDs are retained in a DLQ instead of contaminating state.
    from postgres_sink import load_machine_reference, ensure_telemetry_table, upsert_telemetry
    reference = load_machine_reference()
    if not reference:
        raise RuntimeError("PostgreSQL machine registry is empty; run backend migrations and seed first.")
    reference_df = df.sparkSession.createDataFrame(
        [(machine_id, plant_id) for machine_id, plant_id in reference.items()],
        ["machine_id", "reference_plant_id"],
    )
    enriched = df.join(broadcast(reference_df), "machine_id", "left")
    unknown = enriched.filter(col("reference_plant_id").isNull())
    if not unknown.rdd.isEmpty():
        publish_dlq(unknown, f"{kind}-{batch_id}")
        unknown.write.mode("append").parquet(f"{DATA}/dlq/{kind}")
    valid = (enriched.filter(col("reference_plant_id").isNotNull())
             .withColumn("plant_id", col("reference_plant_id"))
             .drop("reference_plant_id"))
    if valid.rdd.isEmpty():
        return
    valid.write.mode("overwrite").partitionBy("plant_id").parquet(f"{DATA}/bronze/{kind}/batch_id={batch_id}")
    rows = [row.asDict(recursive=True) for row in valid.toLocalIterator()]
    if kind == "telemetry":
        ensure_telemetry_table()
        upsert_telemetry(rows)
    import redis
    client=redis.Redis(host=REDIS_HOST,port=REDIS_PORT,decode_responses=True)
    try:
        marker_pipe = client.pipeline(transaction=False)
        for item in rows:
            marker_pipe.set(
                f"factorypulse:processed:{kind}:{item['event_id']}",
                "1",
                nx=True,
                ex=604800,
            )
        fresh_items = marker_pipe.execute()
        write_pipe = client.pipeline(transaction=False)
        processed_count = 0
        processed_at = datetime.now(timezone.utc)
        for item, is_new in zip(rows, fresh_items):
            # Avoid double-counting production/alerts when Spark retries a batch.
            if not is_new:
                continue
            processed_count += 1
            payload={k:(v.isoformat() if hasattr(v,"isoformat") else v) for k,v in item.items()}
            write_pipe.set(f"factorypulse:{kind}:latest:{item.get('machine_id','unknown')}",json.dumps(payload),ex=86400)
            write_pipe.publish("factorypulse:live",json.dumps({"type":kind,"data":payload}))
            sent_at = item.get("sent_at")
            if sent_at is not None:
                if sent_at.tzinfo is None:
                    sent_at = sent_at.replace(tzinfo=timezone.utc)
                latency_ms = max(0, (processed_at - sent_at).total_seconds() * 1000)
                write_pipe.lpush("factorypulse:metrics:e2e_latency_ms", f"{latency_ms:.2f}")
            if kind=="telemetry" and ((item.get("health") is not None and item["health"] < 50) or item.get("status")=="FAULT"):
                alert={"event_id":item["event_id"],"machine_id":item["machine_id"],"plant_id":item["plant_id"],"event_time":payload["event_time"],"severity":"CRITICAL","message":"Machine health threshold or fault state detected."}
                write_pipe.lpush("factorypulse:alerts",json.dumps(alert)); write_pipe.ltrim("factorypulse:alerts",0,499)
                write_pipe.publish("factorypulse:live",json.dumps({"type":"alert","data":alert}))
            if kind=="production":
                write_pipe.hincrby(f"factorypulse:production:counts:{item['plant_id']}",item.get("event","UNKNOWN"),1)
        if processed_count:
            write_pipe.incrby("factorypulse:metrics:stream_processed_total", processed_count)
            write_pipe.incrby("factorypulse:metrics:hot_writes_total", processed_count)
            write_pipe.ltrim("factorypulse:metrics:e2e_latency_ms", 0, 9999)
            write_pipe.execute()
    finally:
        client.close()

def main():
    spark=SparkSession.builder.appName("FactoryPulseUnifiedStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    telemetry_all=source(spark,"machine-telemetry",telemetry_schema).withWatermark("event_time","5 minutes").dropDuplicatesWithinWatermark(["event_id"])
    telemetry_valid=coalesce(col("temperature_c").between(-20,200)&col("vibration_mm_s").between(0,50)&col("rpm").between(0,5000)&col("current_a").between(0,100)&col("pressure_bar").between(0,50)&col("health").between(0,100)&col("status").isNotNull(),lit(False))
    telemetry_invalid=telemetry_all.filter(~telemetry_valid)
    telemetry=telemetry_all.filter(telemetry_valid)
    production_all=source(spark,"production-events",production_schema).withWatermark("event_time","5 minutes").dropDuplicatesWithinWatermark(["event_id"])
    production_invalid=production_all.filter(col("quantity").isNull() | (col("quantity") < 0))
    production=production_all.filter(col("quantity").isNotNull() & (col("quantity") >= 0))
    telemetry_dlq_q=(telemetry_invalid.selectExpr("CAST(machine_id AS STRING) AS key","to_json(struct(*)) AS value")
        .writeStream.format("kafka").option("kafka.bootstrap.servers",KAFKA).option("topic",DLQ_TOPIC)
        .option("checkpointLocation",CHECKPOINT+"/telemetry_dlq").start())
    production_dlq_q=(production_invalid.selectExpr("CAST(machine_id AS STRING) AS key","to_json(struct(*)) AS value")
        .writeStream.format("kafka").option("kafka.bootstrap.servers",KAFKA).option("topic",DLQ_TOPIC)
        .option("checkpointLocation",CHECKPOINT+"/production_dlq").start())
    telemetry_q=telemetry.writeStream.foreachBatch(lambda d,b:persist_batch(d,b,"telemetry")).option("checkpointLocation",CHECKPOINT+"/telemetry").trigger(processingTime="2 seconds").start()
    production_q=production.writeStream.foreachBatch(lambda d,b:persist_batch(d,b,"production")).option("checkpointLocation",CHECKPOINT+"/production").trigger(processingTime="2 seconds").start()
    metrics=production.groupBy("plant_id",window("event_time","1 minute"),"event").agg(count("*").alias("event_count"))
    metrics_q=metrics.writeStream.outputMode("append").format("parquet").option("path",DATA+"/silver/production_windows").option("checkpointLocation",CHECKPOINT+"/production_windows").start()
    spark.streams.awaitAnyTermination()

if __name__=="__main__": main()
