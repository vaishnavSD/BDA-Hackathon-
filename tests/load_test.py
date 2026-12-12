"""Kafka producer load test; this measures producer rate, not end-to-end latency."""
import argparse,json,os,time,uuid
from datetime import datetime,timezone
from confluent_kafka import Producer
p=argparse.ArgumentParser(); p.add_argument("--rate",type=int,default=1000); p.add_argument("--seconds",type=int,default=60); a=p.parse_args()
producer=Producer({"bootstrap.servers":os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"),"acks":"all","linger.ms":5,"compression.type":"lz4"})
interval=1/max(1,a.rate); start=time.perf_counter(); sent=0
while time.perf_counter()-start<a.seconds:
    now=datetime.now(timezone.utc).isoformat(); event={"schema_version":"1.0","event_id":str(uuid.uuid4()),"event_time":now,"machine_id":f"M{sent%300+1:03d}","plant_id":f"P{sent%3+1:02d}","temperature_c":75.0,"vibration_mm_s":2.2,"rpm":1450,"current_a":9.5,"pressure_bar":5.1,"health":95.0,"status":"RUNNING"}
    producer.produce("machine-telemetry",key=event["machine_id"],value=json.dumps(event)); producer.poll(0); sent+=1
    delay=start+sent*interval-time.perf_counter()
    if delay>0: time.sleep(delay)
pending=producer.flush(30); elapsed=time.perf_counter()-start
print(json.dumps({"sent":sent,"seconds":round(elapsed,2),"producer_events_per_second":round(sent/elapsed,2),"pending":pending}))
