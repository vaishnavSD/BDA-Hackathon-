
import json
import uuid
import subprocess
import sys

from confluent_kafka import Producer

from kafka.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    MACHINE_TELEMETRY_TOPIC,
    PRODUCTION_EVENTS_TOPIC,
    MACHINE_ALERTS_TOPIC,
    MACHINE_DLQ_TOPIC
)


# 1. Create Kafka Producer

def create_producer():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "retries": 5,
        "message.timeout.ms": 10000
    })

    print("Kafka Producer Created Successfully!")

    return producer


# 2. Select topic according to event type

def get_kafka_topic(message):

    message_type = message.get("topic")
    data = message.get("data", {})

    if message_type == "sensor_reading":

        return MACHINE_TELEMETRY_TOPIC

    if message_type == "machine_event":

        event = data.get("event")

        if event == "FAULT":

            return MACHINE_ALERTS_TOPIC

        if event in ["START", "PRODUCTION", "REJECTION"]:

            return PRODUCTION_EVENTS_TOPIC

    return MACHINE_DLQ_TOPIC


# 3. Delivery confirmation

def delivery_report(error, message):

    if error is not None:

        print("Message delivery failed:", error)


# 4. Send message to Kafka

def publish_message(producer, message):

    topic = get_kafka_topic(message)

    data = message.get("data", {})

    data["event_id"] = str(uuid.uuid4())

    data["event_time"] = data.get("timestamp")

    machine_id = data.get("machine_id", "UNKNOWN")

    payload = json.dumps(data)

    while True:

        try:

            producer.produce(
                topic=topic,
                key=machine_id,
                value=payload,
                callback=delivery_report
            )

            producer.poll(0)

            return topic

        except BufferError:

            producer.poll(1)


# 5. Run simulator and publish messages

def run():

    producer = create_producer()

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

            # Ignore debug messages
            if not line.startswith("{"):

                continue

            try:

                message = json.loads(line)

                topic = publish_message(producer, message)

                count += 1

                if count <= 5:

                    print(
                        f"Message sent to {topic}"
                    )

                if count % 100 == 0:

                    producer.flush()

                    print(
                        f"Total messages published: {count}"
                    )

            except json.JSONDecodeError:

                print("Invalid JSON message received")

    except KeyboardInterrupt:

        print("Stopping FactoryPulse Producer...")

    finally:

        process.terminate()

        process.wait()

        remaining = producer.flush(10)

        if remaining:

            print("Messages still pending:", remaining)

        print("Kafka Producer Stopped!")


if __name__ == "__main__":

    run()
