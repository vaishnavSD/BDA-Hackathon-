
import json
from confluent_kafka import Consumer

from kafka.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    ALL_TOPICS
)


consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "factorypulse-test-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True
})


def run_consumer():

    consumer.subscribe(ALL_TOPICS)

    print("FactoryPulse Kafka Consumer Started!")
    print("Listening for messages...\n")

    try:
        while True:

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print("Consumer error:", message.error())
                continue

            data = json.loads(message.value().decode("utf-8"))

            print("--------------------------------")
            print("Topic:", message.topic())
            print("Machine ID:", data.get("machine_id"))
            print("Event ID:", data.get("event_id"))
            print("Event Time:", data.get("event_time"))
            print("Data:", data)

    except KeyboardInterrupt:
        print("\nConsumer stopped!")

    finally:
        consumer.close()


if __name__ == "__main__":
    run_consumer()
