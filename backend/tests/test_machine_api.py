from datetime import datetime, timezone

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.db import get_session
from app.main import app
from app.models import Base, Machine, Plant, Telemetry


@pytest_asyncio.fixture
async def client():
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with sessions() as session:
        session.add(Plant(plant_id="TEST-P1", name="Test Plant"))
        session.add(Machine(machine_id="TEST-M1", plant_id="TEST-P1"))
        session.add(Telemetry(
            event_id="TEST-E1",
            machine_id="TEST-M1",
            event_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            temperature=42.5,
            vibration=1.2,
            pressure=3.4,
            rpm=1200,
            power_consumption=8.5,
        ))
        await session.commit()

    async def override_session():
        async with sessions() as session:
            yield session

    app.dependency_overrides[get_session] = override_session
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_list_machines_reads_database(client):
    response = await client.get("/api/v1/machines")
    assert response.status_code == 200
    assert response.json()["items"] == [{"machine_id": "TEST-M1", "plant_id": "TEST-P1"}]


@pytest.mark.asyncio
async def test_get_machine_returns_404_for_missing_machine(client):
    response = await client.get("/api/v1/machines/unknown")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_live_metrics_reads_and_filters_database(client):
    response = await client.get("/api/v1/metrics/live?machine_id=TEST-M1&limit=10")
    assert response.status_code == 200
    assert response.json()["items"][0]["event_id"] == "TEST-E1"


@pytest.mark.asyncio
async def test_live_metrics_rejects_invalid_time_range(client):
    response = await client.get("/api/v1/metrics/live?start_time=2026-02-01T00:00:00Z&end_time=2026-01-01T00:00:00Z")
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_machine_list_rejects_invalid_limit(client):
    response = await client.get("/api/v1/machines?limit=0")
    assert response.status_code == 422
