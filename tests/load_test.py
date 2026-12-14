"""Generate Kafka load and report broker acknowledgements and stream progress."""
import argparse
import json
import os
import random
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import redis
from confluent_kafka import Producer

PROJECT_ROOT = str(Path(__file__).resolve().parents[1])
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from kafka.config import KAFKA_BOOTSTRAP_SERVERS
from kafka.metrics import CounterReporter
from checkpoint_probe import Probe, RecoveryDiagnostic, ledger_complete


def percentile(samples, value):
    if not samples:
        return 0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * value + 0.999))
    return round(ordered[index], 2)


def pipeline_rates(
    processed_at_delivery_end,
    processed_after_drain,
    delivery_seconds,
    total_run_seconds,
):
    return {
        "stream_eps": round(
            processed_at_delivery_end / max(delivery_seconds, 0.001),
            2,
        ),
        "completion_eps": round(
            processed_after_drain / max(total_run_seconds, 0.001),
            2,
        ),
    }


def build_event(index, run_id, production_ratio):
    now = datetime.now(timezone.utc).isoformat()
    machine_number = index % 300 + 1
    machine_id = f"M{machine_number:03d}"
    common = {
        "schema_version": "1.0",
        "event_id": f"{run_id}-{index}",
        "event_time": now,
        "sent_at": now,
        "load_test_run_id": run_id,
        "load_test_index": index,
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
    probe=None,
):
    metrics = CounterReporter(redis_url)
    redis_client = redis.Redis.from_url(redis_url, decode_responses=True)
    run_id = uuid.uuid4().hex
    run_prefix = f"factorypulse:loadtest:{run_id}"
    processed_key = f"{run_prefix}:processed"
    errors_key = f"{run_prefix}:errors"
    delivery_latencies = deque(maxlen=100000)
    delivered = 0
    errors = 0
    attempted = 0
    next_probe = 30
    target_events = rate * seconds
    producer_batch_size = max(1, min(100, rate // 100))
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

    started = time.perf_counter()
    try:
        for index in range(target_events):
            if index % producer_batch_size == 0:
                scheduled_at = started + index * interval
                delay = scheduled_at - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)

            topic, key, event = build_event(attempted, run_id, production_ratio)
            metrics.increment("simulator_events_total")
            queued_at = time.perf_counter()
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
            attempted += 1
            if attempted % producer_batch_size == 0 or attempted == target_events:
                producer.poll(0)
                if probe and time.perf_counter() - started >= next_probe:
                    elapsed = time.perf_counter() - started
                    probe.tick(elapsed, redis_client, processed_key, delivered)
                    next_probe = elapsed + 1

        production_seconds = time.perf_counter() - started
        pending = producer.flush(60)
        delivery_seconds = time.perf_counter() - started
        processed_at_delivery_end = int(redis_client.get(processed_key) or 0)

        processed = processed_at_delivery_end
        processing_errors = int(redis_client.get(errors_key) or 0)
        wait_started = time.monotonic()
        if wait_for_processing:
            deadline = time.monotonic() + processing_timeout
            while (
                processed + processing_errors < delivered
                and time.monotonic() < deadline
            ):
                time.sleep(1)
                processed = int(redis_client.get(processed_key) or 0)
                processing_errors = int(redis_client.get(errors_key) or 0)

        processing_seconds = time.monotonic() - wait_started
        total_run_seconds = time.perf_counter() - started
        rates = pipeline_rates(
            processed_at_delivery_end,
            processed,
            delivery_seconds,
            total_run_seconds,
        )
        e2e_latencies = [
            float(value) for value in redis_client.lrange(
                f"{run_prefix}:e2e_latency_ms", 0, -1
            )
        ]
        ai_latencies = [
            float(value) for value in redis_client.lrange(
                f"{run_prefix}:ai_latency_ms", 0, -1
            )
        ]
        result = {
            "run_id": run_id,
            "scope": "full_pipeline" if wait_for_processing else "producer_only",
            "target_eps": rate,
            "requested_seconds": seconds,
            "production_seconds": round(production_seconds, 2),
            "delivery_seconds": round(delivery_seconds, 2),
            "attempted": attempted,
            "delivered": delivered,
            "delivery_errors": errors,
            "pending": pending,
            "simulator_eps": round(attempted / production_seconds, 2),
            "kafka_eps": round(delivered / delivery_seconds, 2),
            "kafka_ack_p50_ms": percentile(delivery_latencies, 0.50),
            "kafka_ack_p95_ms": percentile(delivery_latencies, 0.95),
            "kafka_ack_p99_ms": percentile(delivery_latencies, 0.99),
            "processed": processed,
            "processed_at_delivery_end": processed_at_delivery_end,
            "processing_errors": processing_errors,
            "processing_seconds": round(processing_seconds, 2),
            "total_run_seconds": round(total_run_seconds, 2),
            **rates,
            "e2e_p95_ms": percentile(e2e_latencies, 0.95),
            "e2e_samples": len(e2e_latencies),
            "ai_inference_p95_ms": percentile(ai_latencies, 0.95),
            "ai_inference_samples": len(ai_latencies),
        }
        result["all_ids_seen"] = wait_for_processing and ledger_complete(
            redis_client, f"{run_prefix}:seen", target_events
        )
        producer_passed = (
            attempted == delivered == target_events
            and result["simulator_eps"] >= rate * 0.95
            and result["kafka_eps"] >= rate * 0.95
            and errors == 0
            and pending == 0
        )
        pipeline_passed = (
            wait_for_processing
            and processed == delivered
            and result["all_ids_seen"]
            and processing_errors == 0
            and result["stream_eps"] >= rate * 0.95
            and bool(e2e_latencies)
            and result["e2e_p95_ms"] < 3000
            and bool(ai_latencies)
            and result["ai_inference_p95_ms"] < 500
        )
        result["producer_pass"] = producer_passed
        result["pipeline_pass"] = pipeline_passed
        result["pass"] = producer_passed and pipeline_passed
        if probe:
            probe.finish(result)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result["pass"] else 1
    finally:
        if probe:
            probe.pool.shutdown(wait=True)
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
    parser.add_argument("--checkpoint", choices=["3", "final"])
    parser.add_argument("--recovery-diagnostic", action="store_true",
                        help="Standalone worker recovery test, requires --kill-worker")
    parser.add_argument("--kill-worker", action="store_true",
                        help="Kill and restart this Compose project's Spark worker after the steady window")
    args = parser.parse_args()
    if args.recovery_diagnostic and args.checkpoint:
        parser.error("Run the recovery diagnostic separately from checkpoints")
    if args.kill_worker != (args.checkpoint == "final" or args.recovery_diagnostic):
        parser.error("Pair --kill-worker with --checkpoint final or --recovery-diagnostic")
    if args.recovery_diagnostic:
        args.wait_for_processing = True
        if args.seconds < 90:
            parser.error("Recovery diagnostics require at least 90 seconds")
    if args.checkpoint:
        final = args.checkpoint == "final"
        args.rate, args.seconds = (5300, 730) if final else (1100, 360)
        args.wait_for_processing = True
        args.processing_timeout = 900
    if args.wait_for_processing and args.rate * args.seconds > 10000000:
        parser.error("Full-pipeline runs support at most 10 million events")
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
        Probe(5000 if final else 1000) if args.checkpoint else (
            RecoveryDiagnostic() if args.recovery_diagnostic else None
        ),
    ))


if __name__ == "__main__":
    main()
