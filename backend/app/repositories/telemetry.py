from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Telemetry
from app.models import Machine


async def list_live_metrics(
    session: AsyncSession,
    *,
    machine_id: str | None,
    plant_id: str | None,
    start_time: datetime | None,
    end_time: datetime | None,
    limit: int,
) -> list[Telemetry]:
    statement = select(Telemetry).order_by(Telemetry.event_time.desc())
    if machine_id is not None:
        statement = statement.where(Telemetry.machine_id == machine_id)
    if plant_id is not None:
        statement = statement.join(Machine).where(Machine.plant_id == plant_id)
    if start_time is not None:
        statement = statement.where(Telemetry.event_time >= start_time)
    if end_time is not None:
        statement = statement.where(Telemetry.event_time <= end_time)
    result = await session.scalars(statement.limit(limit))
    return list(result)
