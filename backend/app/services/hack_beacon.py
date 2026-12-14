import asyncio
import json
import logging
import math
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import Settings

logger = logging.getLogger(__name__)
BEACON_URL = "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader"
COUNTER_NAMES = (
    "simulator_events_total",
    "kafka_events_total",
    "stream_processed_total",
    "hot_writes_total",
    "ai_scored_total",
)
LATENCY_KEYS = (
    "factorypulse:metrics:e2e_latency_ms",
    "factorypulse:metrics:ai_latency_ms",
)


async def read_metrics(settings: Settings) -> tuple[dict[str, int], list[float], list[float]]:
    if not settings.redis_url:
        raise ValueError("REDIS_URL is required to send measured beacon metrics.")

    client = Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        snapshot = client.pipeline(transaction=True)
        snapshot.mget(
            *(f"factorypulse:metrics:{name}" for name in COUNTER_NAMES),
            "factorypulse:metrics:gold_rows",
            "factorypulse:metrics:dq_checks_total",
            "factorypulse:metrics:ws_clients",
        )
        for key in LATENCY_KEYS:
            snapshot.lrange(key, 0, -1)
        values, latencies, ai_latencies = await snapshot.execute()
        counters = {
            name: int(values[index] or 0)
            for index, name in enumerate(COUNTER_NAMES)
        }
        counters["gold_rows"] = int(values[5] or 0)
        counters["dq_checks"] = int(values[6] or 0)
        counters["ws_clients"] = int(values[7] or 0)
        return (
            counters,
            [float(value) for value in latencies],
            [float(value) for value in ai_latencies],
        )
    finally:
        await client.aclose()


def _rate(current: int, previous: int, elapsed_seconds: float) -> int:
    if elapsed_seconds <= 0:
        return 0
    return max(0, round((current - previous) / elapsed_seconds))


def _p95(values: list[float]) -> float:
    if not values:
        return 0
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)], 2)


def build_beacon_metrics(
    current: dict[str, int],
    previous: dict[str, int] | None,
    elapsed_seconds: float,
    e2e_latencies: list[float],
    ai_latencies: list[float],
    settings: Settings,
) -> dict[str, int | float]:
    previous = previous or {}
    kafka_total = current["kafka_events_total"]
    processed_total = current["stream_processed_total"]
    return {
        "sim_eps": _rate(
            current["simulator_events_total"],
            previous.get("simulator_events_total", current["simulator_events_total"]),
            elapsed_seconds,
        ),
        "kafka_eps": _rate(
            kafka_total,
            previous.get("kafka_events_total", kafka_total),
            elapsed_seconds,
        ),
        "partitions": settings.kafka_topic_partitions,
        "stream_eps": _rate(
            processed_total,
            previous.get("stream_processed_total", processed_total),
            elapsed_seconds,
        ),
        "lag": max(0, kafka_total - processed_total),
        "hot_writes_ps": _rate(
            current["hot_writes_total"],
            previous.get("hot_writes_total", current["hot_writes_total"]),
            elapsed_seconds,
        ),
        "ai_scored_ps": _rate(
            current["ai_scored_total"],
            previous.get("ai_scored_total", current["ai_scored_total"]),
            elapsed_seconds,
        ),
        "ai_p95_ms": _p95(ai_latencies),
        "e2e_p95_ms": _p95(e2e_latencies),
        "ws_clients": current["ws_clients"],
        "gold_rows": current["gold_rows"],
        "dq_checks": current["dq_checks"],
        "produced_total": kafka_total,
        "processed_total": processed_total,
    }


def send_beacon(settings: Settings, metrics: dict[str, int | float]) -> None:
    payload = {
        "action": "hack_beacon",
        "hack": settings.hack_beacon_hack,
        "team": settings.hack_beacon_team,
        "key": settings.hack_beacon_key,
        "m": metrics,
    }
    request = Request(
        BEACON_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "apikey": settings.hack_beacon_api_key or "",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urlopen(request, timeout=5) as response:
        if not 200 <= response.status < 300:
            raise URLError(f"Beacon returned HTTP {response.status}")
        logger.info("Hackathon beacon accepted (HTTP %s)", response.status)


async def run_hack_beacon(settings: Settings) -> None:
    previous = None
    previous_at = time.monotonic()
    while True:
        try:
            current, e2e_latencies, ai_latencies = await read_metrics(settings)
            now = time.monotonic()
            metrics = build_beacon_metrics(
                current,
                previous,
                now - previous_at,
                e2e_latencies,
                ai_latencies,
                settings,
            )
            # A single snapshot cannot establish a measured rate.
            has_baseline = previous is not None
            previous = current
            previous_at = now
            if has_baseline:
                await asyncio.to_thread(send_beacon, settings, metrics)
        except (OSError, TimeoutError, URLError, RedisError, ValueError):
            logger.exception("Measured hackathon beacon update failed")
        await asyncio.sleep(settings.hack_beacon_interval_seconds)
