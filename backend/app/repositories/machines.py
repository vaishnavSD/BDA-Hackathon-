from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Machine


async def list_machines(
    session: AsyncSession, limit: int, plant_id: str | None = None
) -> list[Machine]:
    statement = select(Machine)
    if plant_id is not None:
        statement = statement.where(Machine.plant_id == plant_id)
    result = await session.scalars(
        statement.order_by(Machine.machine_id).limit(limit)
    )
    return list(result)


async def get_machine(session: AsyncSession, machine_id: str) -> Machine | None:
    return await session.get(Machine, machine_id)
