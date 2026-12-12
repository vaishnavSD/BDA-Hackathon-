from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Plant


async def list_plants(session: AsyncSession) -> list[Plant]:
    result = await session.scalars(select(Plant).order_by(Plant.name, Plant.plant_id))
    return list(result)


async def get_plant(session: AsyncSession, plant_id: str) -> Plant | None:
    return await session.get(Plant, plant_id)


async def create_plant(session: AsyncSession, plant_id: str, name: str) -> Plant:
    plant = Plant(plant_id=plant_id, name=name)
    session.add(plant)
    await session.commit()
    await session.refresh(plant)
    return plant
