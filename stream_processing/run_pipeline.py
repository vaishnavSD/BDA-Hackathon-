"""Spark Structured Streaming: validate, deduplicate, watermark, persist and publish live state."""
import json, os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp, window, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

KAFKA=os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:9092")
DATA=os.getenv("FACTORYPULSE_DATA","/opt/factorypulse/data")
CHECKPOINT=os.getenv("CHECKPOINT_BASE_PATH",DATA+"/checkpoints")
REDIS_HOST=os.getenv("REDIS_HOST","redis")
REDIS_PORT=int(os.getenv("REDIS_PORT","6379"))
telemetry_schema=StructType([StructField("schema_version",StringType()),StructField("event_id",StringType()),StructField("event_time",StringType()),StructField("timestamp",StringType()),StructField("machine_id",StringType()),StructField("plant_id",StringType()),StructField("temperature_c",DoubleType()),StructField("vibration_mm_s",DoubleType()),StructField("rpm",IntegerType()),StructField("current_a",DoubleType()),StructField("pressure_bar",DoubleType()),StructField("health",DoubleType()),StructField("status",StringType())])
production_schema=StructType([StructField("schema_version",StringType()),StructField("event_id",StringType()),StructField("event_time",StringType()),StructField("timestamp",StringType()),StructField("machine_id",StringType()),StructField("plant_id",StringType()),StructField("event",StringType()),StructField("quantity",IntegerType()),StructField("operator_id",StringType())])

def source(spark,topic,schema):
    raw=spark.readStream.format("kafka").option("kafka.bootstrap.servers",KAFKA).option("subscribe",topic).option("startingOffsets","earliest").option("failOnDataLoss","false").load()
    parsed=raw.select(from_json(col("value").cast("string"),schema).alias("v")).select("v.*")
    ts=col("event_time") if "event_time" in parsed.columns else col("timestamp")
    return parsed.withColumn("event_time",to_timestamp(ts)).withColumn("ingested_at",current_timestamp()).filter(col("event_id").isNotNull() & col("machine_id").isNotNull() & col("plant_id").isNotNull() & col("event_time").isNotNull())

def persist_batch(df,batch_id,kind):
    if df.rdd.isEmpty(): return
    df.write.mode("append").partitionBy("plant_id").parquet(f"{DATA}/bronze/{kind}")
    import redis
    client=redis.Redis(host=REDIS_HOST,port=REDIS_PORT,decode_responses=True)
    try:
        for row in df.toLocalIterator():
            item=row.asDict(recursive=True)
            payload={k:(v.isoformat() if hasattr(v,"isoformat") else v) for k,v in item.items()}
            client.set(f"factorypulse:{kind}:latest:{item.get('machine_id','unknown')}",json.dumps(payload),ex=86400)
            client.publish("factorypulse:live",json.dumps({"type":kind,"data":payload}))
            if kind=="telemetry" and ((item.get("health") is not None and item["health"] < 50) or item.get("status")=="FAULT"):
                alert={"event_id":item["event_id"],"machine_id":item["machine_id"],"plant_id":item["plant_id"],"event_time":payload["event_time"],"severity":"CRITICAL","message":"Machine health threshold or fault state detected."}
                client.lpush("factorypulse:alerts",json.dumps(alert)); client.ltrim("factorypulse:alerts",0,499)
                client.publish("factorypulse:live",json.dumps({"type":"alert","data":alert}))
            if kind=="production":
                client.hincrby(f"factorypulse:production:counts:{item['plant_id']}",item.get("event","UNKNOWN"),1)
    finally:
        client.close()

def main():
    spark=SparkSession.builder.appName("FactoryPulseUnifiedStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    telemetry=source(spark,"machine-telemetry",telemetry_schema).withWatermark("event_time","5 minutes").dropDuplicatesWithinWatermark(["event_id"])
    telemetry=telemetry.filter(col("temperature_c").between(-20,200)&col("vibration_mm_s").between(0,50)&col("rpm").between(0,5000))
    production=source(spark,"production-events",production_schema).withWatermark("event_time","5 minutes").dropDuplicatesWithinWatermark(["event_id"])
    telemetry_q=telemetry.writeStream.foreachBatch(lambda d,b:persist_batch(d,b,"telemetry")).option("checkpointLocation",CHECKPOINT+"/telemetry").trigger(processingTime="2 seconds").start()
    production_q=production.writeStream.foreachBatch(lambda d,b:persist_batch(d,b,"production")).option("checkpointLocation",CHECKPOINT+"/production").trigger(processingTime="2 seconds").start()
    metrics=production.groupBy("plant_id",window("event_time","1 minute"),"event").agg(count("*").alias("event_count"))
    metrics_q=metrics.writeStream.outputMode("append").format("parquet").option("path",DATA+"/silver/production_windows").option("checkpointLocation",CHECKPOINT+"/production_windows").start()
    spark.streams.awaitAnyTermination()

if __name__=="__main__": main()
