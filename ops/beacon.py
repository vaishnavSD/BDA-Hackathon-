"""Optional FactoryPulse hackathon grader beacon.

Reads real Kafka topic offsets and Redis counters, then reports one snapshot
every 10 seconds. Missing/unimplemented subsystems are reported as zero.
"""
import logging
import os
import signal
import time

import requests
import redis
from kafka import KafkaConsumer, TopicPartition

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("factorypulse.beacon")

URL = os.getenv("HACKATHON_BEACON_URL", "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader")
API_KEY = os.getenv("HACKATHON_PUBLIC_API_KEY", "")
BEACON_KEY = os.getenv("HACKATHON_BEACON_KEY", "")
HACK = int(os.getenv("HACKATHON_HACK_ID", "1"))
TEAM = int(os.getenv("HACKATHON_TEAM_ID", "12"))
INTERVAL = max(10, int(os.getenv("HACKATHON_BEACON_INTERVAL_SECONDS", "10")))
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
TOPICS = [x.strip() for x in os.getenv("HACKATHON_KAFKA_TOPICS", "machine-telemetry,production-events").split(",") if x.strip()]

running = True

def stop(*_):
    global running
    running = False

signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def read_offsets(consumer):
    """Return total topic offsets and machine-telemetry offsets."""
    partitions = {}
    for topic in TOPICS:
        found = consumer.partitions_for_topic(topic) or set()
        partitions[topic] = [TopicPartition(topic, p) for p in found]
    all_tps = [tp for values in partitions.values() for tp in values]
    if not all_tps:
        return 0, 0
    offsets = consumer.end_offsets(all_tps)
    total = sum(offsets.values())
    telemetry = sum(offsets.get(tp, 0) for tp in partitions.get("machine-telemetry", []))
    return total, telemetry


def number(client, key):
    try:
        return int(client.get(key) or 0)
    except (TypeError, ValueError):
        return 0


def main():
    if not API_KEY or not BEACON_KEY:
        log.error("Beacon disabled: set HACKATHON_PUBLIC_API_KEY and HACKATHON_BEACON_KEY.")
        return
    consumer = KafkaConsumer(bootstrap_servers=KAFKA, request_timeout_ms=5000,
                             api_version_auto_timeout_ms=5000, enable_auto_commit=False)
    cache = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=3)
    session = requests.Session()
    headers = {"apikey": API_KEY, "Content-Type": "application/json"}
    previous_total = previous_telemetry = previous_processed = previous_hot = 0
    previous_at = time.monotonic()

    try:
        while running:
            started = time.monotonic()
            try:
                total, telemetry = read_offsets(consumer)
                processed = number(cache, "factorypulse:metrics:processed_total")
                hot_writes = number(cache, "factorypulse:metrics:hot_writes_total")
                elapsed = max(started - previous_at, 0.001)
                produced_delta = max(total - previous_total, 0)
                telemetry_delta = max(telemetry - previous_telemetry, 0)
                processed_delta = max(processed - previous_processed, 0)
                hot_delta = max(hot_writes - previous_hot, 0)
                payload = {
                    "action": "hack_beacon", "hack": HACK, "team": TEAM,
                    "key": BEACON_KEY,
                    "m": {
                        "sim_eps": round(telemetry_delta / elapsed, 2),
                        "kafka_eps": round(produced_delta / elapsed, 2),
                        "partitions": sum(len(consumer.partitions_for_topic(t) or []) for t in TOPICS),
                        "stream_eps": round(processed_delta / elapsed, 2),
                        "lag": max(total - processed, 0),
                        "hot_writes_ps": round(hot_delta / elapsed, 2),
                        "ai_scored_ps": round(number(cache, "factorypulse:metrics:ai_scored_total") / INTERVAL, 2),
                        "ai_p95_ms": number(cache, "factorypulse:metrics:ai_p95_ms"),
                        "e2e_p95_ms": number(cache, "factorypulse:metrics:e2e_p95_ms"),
                        "ws_clients": number(cache, "factorypulse:metrics:ws_clients"),
                        "gold_rows": number(cache, "factorypulse:metrics:gold_rows"),
                        "dq_checks": number(cache, "factorypulse:metrics:dq_checks_total"),
                        "produced_total": total,
                        "processed_total": processed,
                    },
                }
                response = session.post(URL, headers=headers, json=payload, timeout=5)
                response.raise_for_status()
                log.info("Grader beacon accepted: produced=%s processed=%s lag=%s",
                         total, processed, payload["m"]["lag"])
                previous_total, previous_telemetry = total, telemetry
                previous_processed, previous_hot = processed, hot_writes
                previous_at = started
            except Exception as exc:
                # Grader/network outages must never stop the data pipeline.
                log.warning("Beacon send/metrics read failed (%s); will retry.", type(exc).__name__)
            remaining = INTERVAL - (time.monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)
    finally:
        session.close()
        cache.close()
        consumer.close()


if __name__ == "__main__":
    main()
