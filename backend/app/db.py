"""Async SQLAlchemy engine and request-scoped session management."""

from collections.abc import AsyncIterator

from fastapi import HTTPException, status
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)

from app.config import get_settings


def make_database_url(url: str) -> str:
    """Convert the Compose/local PostgreSQL URL to the asyncpg dialect."""
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+asyncpg://", 1)
    if url.startswith("postgres://"):
        return url.replace("postgres://", "postgresql+asyncpg://", 1)
    return url


def create_database_engine(url: str) -> AsyncEngine:
    return create_async_engine(make_database_url(url), pool_pre_ping=True)


_database_url = get_settings().database_url
engine = create_database_engine(_database_url) if _database_url else None
SessionFactory = (
    async_sessionmaker(engine, expire_on_commit=False)
    if engine is not None
    else None
)


async def get_session() -> AsyncIterator[AsyncSession]:
    if SessionFactory is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database is not configured.",
        )
    async with SessionFactory() as session:
        yield session
