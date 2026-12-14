"""Publish the independent production simulator stream to Kafka.

The simulator deliberately emits duplicate and late events. This producer
preserves event_id/event_time so Spark can exercise event-time deduplication
and watermark handling.
"""
import json
import subprocess
import sys
from datetime import datetime, timezone

from confluent_kafka import Producer

from kafka.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    PRODUCTION_EVENTS_TOPIC,
    MACHINE_DLQ_TOPIC,
)
from kafka.metrics import CounterReporter


def delivery_report(metrics, error, message):
    if error is not None:
        metrics.increment("kafka_delivery_errors_total")
        print(f"Kafka delivery failed: {error}", file=sys.stderr)
    else:
        metrics.increment("kafka_events_total")


def main():
    metrics = CounterReporter()
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 10,
        "message.timeout.ms": 30000,
    })
    process = subprocess.Popen(
        [sys.executable, "-m", "simulator.production_simulator"],
        stdout=subprocess.PIPE,
        stderr=None,
        text=True,
        encoding="utf-8",
        bufsize=1,
    )
    sent = 0
    try:
        for line in process.stdout:
            line = line.strip()
            if not line:
                continue
            metrics.increment("simulator_events_total")
            try:
                envelope = json.loads(line)
                event = envelope.get("data")
                if envelope.get("topic") != "production_event" or not isinstance(event, dict):
                    raise ValueError("Expected production_event envelope with object data")
                event.setdefault("sent_at", datetime.now(timezone.utc).isoformat())
                required = ("event_id", "event_time", "machine_id", "plant_id", "event", "quantity")
                missing = [field for field in required if event.get(field) is None]
                if missing:
                    raise ValueError(f"Missing required fields: {missing}")
                producer.produce(
                    PRODUCTION_EVENTS_TOPIC,
                    key=str(event["machine_id"]),
                    value=json.dumps(event),
                    callback=lambda error, message: delivery_report(metrics, error, message),
                )
                producer.poll(0)
                sent += 1
                if sent % 100 == 0:
                    producer.flush(10)
                    print(f"Production events published: {sent}", flush=True)
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                dead_letter = {
                    "raw_message": line,
                    "validation_error": str(exc),
                    "received_at": datetime.now(timezone.utc).isoformat(),
                }
                producer.produce(
                    MACHINE_DLQ_TOPIC,
                    key="production",
                    value=json.dumps(dead_letter),
                    callback=lambda error, message: delivery_report(metrics, error, message),
                )
                producer.poll(0)
    except KeyboardInterrupt:
        pass
    finally:
        if process.stdout:
            process.stdout.close()
        process.terminate()
        process.wait(timeout=10)
        remaining = producer.flush(30)
        metrics.close()
        if remaining:
            print(f"Messages still pending at shutdown: {remaining}", file=sys.stderr)
        print(f"Production producer stopped; published {sent} events.", flush=True)


if __name__ == "__main__":
    main()
