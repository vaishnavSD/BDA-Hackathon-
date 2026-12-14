
import json
import uuid
import subprocess
import sys
from pathlib import Path
from datetime import datetime, timezone

from confluent_kafka import Producer
from jsonschema import validate, ValidationError, FormatChecker

from kafka.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    MACHINE_TELEMETRY_TOPIC,
    PRODUCTION_EVENTS_TOPIC,
    MACHINE_ALERTS_TOPIC,
    MACHINE_DLQ_TOPIC
)
from kafka.metrics import CounterReporter


# 1. Load JSON schemas

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"

with open(SCHEMA_DIR / "sensor_reading_schema.json", "r") as file:
    SENSOR_SCHEMA = json.load(file)

with open(SCHEMA_DIR / "machine_event_schema.json", "r") as file:
    EVENT_SCHEMA = json.load(file)


# 2. Create Kafka Producer

def create_producer():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 5,
        "message.timeout.ms": 10000,
        "linger.ms": 5,
        "compression.type": "lz4",
    })

    print("Kafka Producer Created Successfully!")

    return producer


# 3. Delivery confirmation

def delivery_report(metrics, error, message):

    if error is not None:
        metrics.increment("kafka_delivery_errors_total")
        print("Message delivery failed:", error)
    else:
        metrics.increment("kafka_events_total")


# 4. Send message to Kafka

def send_to_kafka(producer, topic, key, payload, metrics):

    while True:

        try:

            producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(payload),
                callback=lambda error, message: delivery_report(metrics, error, message)
            )

            producer.poll(0)

            return

        except BufferError:

            print("Kafka queue full. Waiting...")
            producer.poll(1)


# 5. Validate and route messages

def publish_message(producer, message, metrics):

    machine_id = "UNKNOWN"

    try:

        if not isinstance(message, dict):
            raise ValueError("Message must be a dictionary")

        message_type = message.get("topic")
        data = message.get("data")

        if not isinstance(data, dict):
            raise ValueError("Message data must be a dictionary")

        data = data.copy()

        now = datetime.now(timezone.utc).isoformat()
        data.setdefault("event_id", str(uuid.uuid4()))
        data.setdefault("event_time", data.get("timestamp") or now)
        data.setdefault("sent_at", now)
        if message_type == "machine_event":
            data["quantity"] = 1 if data.get("event") == "PRODUCTION" else 0

        machine_id = data.get("machine_id", "UNKNOWN")

        if message_type == "sensor_reading":

            validate(
                instance=data,
                schema=SENSOR_SCHEMA,
                format_checker=FormatChecker()
            )

            topic = MACHINE_TELEMETRY_TOPIC

        elif message_type == "machine_event":

            validate(
                instance=data,
                schema=EVENT_SCHEMA,
                format_checker=FormatChecker()
            )

            event = data.get("event")

            if event == "FAULT":
                topic = MACHINE_ALERTS_TOPIC

            elif event in ["START", "PRODUCTION", "REJECTION"]:
                topic = PRODUCTION_EVENTS_TOPIC

            else:
                raise ValueError("Unsupported machine event")

        else:
            raise ValueError("Unsupported message type")

        send_to_kafka(producer, topic, machine_id, data, metrics)

        return topic

    except (ValidationError, ValueError) as error:

        print("Invalid message:", error)

        dlq_message = {
            "original_message": message,
            "validation_error": str(error),
            "received_at": datetime.now(timezone.utc).isoformat()
        }

        send_to_kafka(
            producer,
            MACHINE_DLQ_TOPIC,
            machine_id,
            dlq_message,
            metrics
        )

        return MACHINE_DLQ_TOPIC


# 6. Run simulator and publish messages

def run():

    metrics = CounterReporter()
    producer = create_producer()

    print("FactoryPulse JSON schemas loaded successfully!")
    print("Starting FactoryPulse Simulator...")

    process = subprocess.Popen(
        [sys.executable, "-m", "simulator.simulator"],
        stdout=subprocess.PIPE,
        stderr=None,
        text=True,
        encoding="utf-8",
        bufsize=1
    )

    count = 0

    try:

        for line in process.stdout:

            line = line.strip()

            if not line.startswith("{"):
                continue

            try:

                message = json.loads(line)

                metrics.increment("simulator_events_total")
                topic = publish_message(producer, message, metrics)

                count += 1

                if count <= 5:
                    print(f"Message sent to {topic}")

                if count % 1000 == 0:
                    print(f"Total messages processed: {count}", flush=True)

            except json.JSONDecodeError as error:

                print("Invalid JSON received:", error)

                dlq_message = {
                    "raw_message": line,
                    "validation_error": "Invalid JSON",
                    "received_at": datetime.now(timezone.utc).isoformat()
                }

                send_to_kafka(
                    producer,
                    MACHINE_DLQ_TOPIC,
                    "UNKNOWN",
                    dlq_message,
                    metrics
                )

    except KeyboardInterrupt:

        print("Stopping FactoryPulse Producer...")

    finally:

        process.terminate()
        process.wait()

        remaining = producer.flush(10)
        metrics.close()

        if remaining:
            print("Messages still pending:", remaining)

        print("Kafka Producer Stopped!")


if __name__ == "__main__":
    run()
