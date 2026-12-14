import logging
import os

import redis

LOGGER = logging.getLogger(__name__)


def publish_batch_metrics(gold_rows=None, dq_checks=None):
    client = redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=2,
    )
    try:
        pipeline = client.pipeline(transaction=False)
        if gold_rows is not None:
            pipeline.set("factorypulse:metrics:gold_rows", gold_rows)
        if dq_checks is not None:
            pipeline.incrby("factorypulse:metrics:dq_checks_total", dq_checks)
        pipeline.execute()
    except redis.RedisError as exc:
        LOGGER.warning("Could not publish batch metrics to Redis: %s", exc)
    finally:
        client.close()
