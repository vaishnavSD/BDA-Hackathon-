import logging

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.config import Settings
from app.db import engine

logger = logging.getLogger(__name__)


async def check_postgres(settings: Settings) -> tuple[str, str | None]:
    if not settings.database_url:
        return "unconfigured", "DATABASE_URL is not set"
    if engine is None:
        return "unavailable", "Database engine is not initialized."
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
        return "available", None
    except SQLAlchemyError as exc:
        logger.warning("PostgreSQL health check failed: %s", type(exc).__name__)
        return "unavailable", "Connection check failed; verify DATABASE_URL and database availability."


async def check_redis(settings: Settings) -> tuple[str, str | None]:
    if not settings.redis_url:
        return "unconfigured", "REDIS_URL is not set"
    try:
        from redis.asyncio import Redis

        client = Redis.from_url(settings.redis_url, socket_connect_timeout=2)
        try:
            await client.ping()
        finally:
            await client.aclose()
        return "available", None
    except Exception as exc:
        logger.warning("Redis health check failed: %s", type(exc).__name__)
        return "unavailable", "Connection check failed; verify REDIS_URL and Redis availability."
