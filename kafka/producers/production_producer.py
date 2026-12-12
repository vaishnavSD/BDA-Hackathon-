"""Publish the independent production simulator stream to Kafka."""
import json, os, subprocess, sys
from pathlib import Path
from confluent_kafka import Producer
from jsonschema import validate, ValidationError, FormatChecker
from kafka.config import KAFKA_BOOTSTRAP_SERVERS, PRODUCTION_EVENTS_TOPIC, MACHINE_DLQ_TOPIC

SCHEMA=json.loads((Path(__file__).resolve().parents[1]/"schemas"/"production_event_schema.json").read_text())
def main():
    producer=Producer({"bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS,"acks":"all","retries":5,"enable.idempotence":True})
    process=subprocess.Popen([sys.executable,"-m","simulator.production_simulator"],stdout=subprocess.PIPE,text=True,bufsize=1)
    try:
        for line in process.stdout:
            try:
                envelope=json.loads(line); data=envelope["data"]
                validate(data,SCHEMA,format_checker=FormatChecker())
                producer.produce(PRODUCTION_EVENTS_TOPIC,key=data["machine_id"],value=json.dumps(data))
                producer.poll(0)
            except (ValueError,KeyError,ValidationError) as exc:
                producer.produce(MACHINE_DLQ_TOPIC,key="UNKNOWN",value=json.dumps({"raw":line,"error":str(exc)})); producer.poll(0)
    except KeyboardInterrupt:
        pass
    finally:
        process.terminate(); process.wait(); producer.flush(10)
if __name__=="__main__": main()
