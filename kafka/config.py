import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

MACHINE_TELEMETRY_TOPIC = "machine-telemetry"
PRODUCTION_EVENTS_TOPIC = "production-events"
WORKFORCE_EVENTS_TOPIC = "workforce-events"
SAFETY_EVENTS_TOPIC = "safety-events"
MACHINE_ALERTS_TOPIC = "machine-alerts"
MACHINE_DLQ_TOPIC = "machine-dlq"

ALL_TOPICS = [
    MACHINE_TELEMETRY_TOPIC,
    PRODUCTION_EVENTS_TOPIC,
    WORKFORCE_EVENTS_TOPIC,
    SAFETY_EVENTS_TOPIC,
    MACHINE_ALERTS_TOPIC,
    MACHINE_DLQ_TOPIC
]