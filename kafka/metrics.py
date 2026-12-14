import logging
import os
import time
from collections import defaultdict

import redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class CounterReporter:
    def __init__(self, url=None):
        self.client = redis.Redis.from_url(
            url or os.getenv("REDIS_URL", "redis://redis:6379/0"),
            decode_responses=True,
            socket_connect_timeout=1,
            socket_timeout=1,
        )
        self.pending = defaultdict(int)
        self.last_flush = time.monotonic()

    def increment(self, name, amount=1):
        self.pending[name] += amount
        if time.monotonic() - self.last_flush >= 1:
            self.flush()

    def flush(self):
        if not self.pending:
            self.last_flush = time.monotonic()
            return
        pipeline = self.client.pipeline(transaction=False)
        for name, amount in self.pending.items():
            pipeline.incrby(f"factorypulse:metrics:{name}", amount)
        try:
            pipeline.execute()
        except RedisError:
            logger.exception("Unable to publish producer metrics to Redis")
            return
        self.pending.clear()
        self.last_flush = time.monotonic()

    def close(self):
        self.flush()
        self.client.close()
