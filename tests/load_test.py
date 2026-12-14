"""Generate Kafka load and report broker acknowledgements and stream progress."""
import argparse
import json
import os
import random
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import redis
from confluent_kafka import Producer

from kafka.config import KAFKA_BOOTSTRAP_SERVERS
from kafka.metrics import CounterReporter


PROCESSED_KEY = "factorypulse:metrics:stream_processed_total"
LATENCY_KEY = "factorypulse:metrics:e2e_latency_ms"


def percentile(samples, value):
    if not samples:
        return 0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * value + 0.999))
    return round(ordered[index], 2)


def build_event(index, run_id, production_ratio):
    now = datetime.now(timezone.utc).isoformat()
    machine_number = index % 300 + 1
    machine_id = f"M{machine_number:03d}"
    common = {
        "schema_version": "1.0",
        "event_id": f"{run_id}-{index}",
        "event_time": now,
        "sent_at": now,
        "machine_id": machine_id,
        "plant_id": f"P{((machine_number - 1) % 3) + 1:02d}",
    }
    if random.random() < production_ratio:
        return "production-events", machine_id, {
            **common,
            "event": "PRODUCTION",
            "quantity": 1,
            "operator_id": f"OP{index % 50 + 1:03d}",
        }
    return "machine-telemetry", machine_id, {
        **common,
        "timestamp": now,
        "temperature_c": 75.0,
        "vibration_mm_s": 2.2,
        "rpm": 1450,
        "current_a": 9.5,
        "pressure_bar": 5.1,
        "health": 95.0,
        "status": "RUNNING",
    }


def run_load_test(
    rate,
    seconds,
    bootstrap_servers,
    redis_url,
    production_ratio,
    wait_for_processing,
    processing_timeout,
):
    metrics = CounterReporter(redis_url)
    redis_client = redis.Redis.from_url(redis_url, decode_responses=True)
    baseline = int(redis_client.get(PROCESSED_KEY) or 0)
    run_id = uuid.uuid4().hex
    delivery_latencies = deque(maxlen=100000)
    delivered = 0
    errors = 0
    attempted = 0
    started = time.perf_counter()
    end_at = started + seconds
    next_send_at = started
    interval = 1 / rate

    def on_delivery(error, _message, queued_at):
        nonlocal delivered, errors
        if error is not None:
            errors += 1
            metrics.increment("kafka_delivery_errors_total")
            return
        delivered += 1
        delivery_latencies.append((time.perf_counter() - queued_at) * 1000)
        metrics.increment("kafka_events_total")

    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 5,
        "batch.size": 131072,
        "message.timeout.ms": 30000,
    })

    try:
        while time.perf_counter() < end_at:
            delay = next_send_at - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            queued_at = time.perf_counter()
            topic, key, event = build_event(attempted, run_id, production_ratio)
            metrics.increment("simulator_events_total")
            while True:
                try:
                    producer.produce(
                        topic,
                        key=key,
                        value=json.dumps(event),
                        callback=lambda error, message, sent_at=queued_at: on_delivery(
                            error, message, sent_at
                        ),
                    )
                    break
                except BufferError:
                    producer.poll(0.1)
            producer.poll(0)
            attempted += 1
            next_send_at += interval
            now = time.perf_counter()
            if next_send_at < now - interval:
                next_send_at = now

        production_seconds = time.perf_counter() - started
        pending = producer.flush(60)

        processed = int(redis_client.get(PROCESSED_KEY) or 0) - baseline
        if wait_for_processing:
            deadline = time.monotonic() + processing_timeout
            while processed < delivered and time.monotonic() < deadline:
                time.sleep(1)
                processed = int(redis_client.get(PROCESSED_KEY) or 0) - baseline

        e2e_latencies = [
            float(value)
            for value in redis_client.lrange(LATENCY_KEY, 0, -1)
        ]
        result = {
            "run_id": run_id,
            "target_eps": rate,
            "requested_seconds": seconds,
            "production_seconds": round(production_seconds, 2),
            "attempted": attempted,
            "delivered": delivered,
            "delivery_errors": errors,
            "pending": pending,
            "simulator_eps": round(attempted / production_seconds, 2),
            "kafka_eps": round(delivered / production_seconds, 2),
            "kafka_ack_p50_ms": percentile(delivery_latencies, 0.50),
            "kafka_ack_p95_ms": percentile(delivery_latencies, 0.95),
            "kafka_ack_p99_ms": percentile(delivery_latencies, 0.99),
            "processed": processed,
            "stream_eps": round(processed / production_seconds, 2),
            "e2e_p95_ms": percentile(e2e_latencies, 0.95),
        }
        passed = (
            result["simulator_eps"] >= rate * 0.95
            and result["kafka_eps"] >= rate * 0.95
            and errors == 0
            and pending == 0
            and (not wait_for_processing or processed >= delivered)
        )
        result["pass"] = passed
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if passed else 1
    finally:
        metrics.close()
        redis_client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=int, default=1000, help="target events per second")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument(
        "--redis-url",
        default=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
    )
    parser.add_argument("--production-ratio", type=float, default=0.1)
    parser.add_argument("--wait-for-processing", action="store_true")
    parser.add_argument("--processing-timeout", type=int, default=120)
    args = parser.parse_args()
    if args.rate <= 0 or args.seconds <= 0 or args.processing_timeout <= 0:
        parser.error("rate, seconds, and processing-timeout must be positive.")
    if not 0 <= args.production_ratio <= 1:
        parser.error("production-ratio must be between 0 and 1.")
    raise SystemExit(run_load_test(
        args.rate,
        args.seconds,
        args.bootstrap_servers,
        args.redis_url,
        args.production_ratio,
        args.wait_for_processing,
        args.processing_timeout,
    ))


if __name__ == "__main__":
    main()
