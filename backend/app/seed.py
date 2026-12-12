"""Idempotently seed the demo plants and machine registry for a fresh local database."""
import asyncio
from sqlalchemy import text
from app.config import get_settings
from app.db import create_database_engine

async def seed():
    url=get_settings().database_url
    if not url:
        raise RuntimeError("DATABASE_URL is required to seed FactoryPulse.")
    engine=create_database_engine(url)
    async with engine.begin() as conn:
        for i in range(1,4):
            plant=f"P{i:02d}"
            await conn.execute(text("INSERT INTO plants (plant_id, name) VALUES (:id, :name) ON CONFLICT (plant_id) DO NOTHING"),
                               {"id":plant,"name":f"Factory Plant {i}"})
        for i in range(1,301):
            machine=f"M{i:03d}"; plant=f"P{((i-1)%3)+1:02d}"
            await conn.execute(text("INSERT INTO machines (machine_id, plant_id) VALUES (:machine, :plant) ON CONFLICT (machine_id) DO NOTHING"),
                               {"machine":machine,"plant":plant})
    await engine.dispose()

if __name__=="__main__":
    asyncio.run(seed())
