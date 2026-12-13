from datetime import datetime

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Machine, Telemetry


async def list_live_metrics(
    session: AsyncSession,
    *,
    machine_id: str | None,
    plant_id: str | None,
    start_time: datetime | None,
    end_time: datetime | None,
    limit: int,
) -> list:
    """Read Spark events first, falling back to legacy ORM telemetry rows."""
    statement = text(
        """
        SELECT event_id, machine_id, event_time,
               temperature_c AS temperature,
               vibration_mm_s AS vibration,
               pressure_bar AS pressure,
               rpm,
               NULL::double precision AS power_consumption
        FROM factorypulse_telemetry_events
        WHERE (:machine_id IS NULL OR machine_id = :machine_id)
          AND (:plant_id IS NULL OR plant_id = :plant_id)
          AND (:start_time IS NULL OR event_time >= :start_time)
          AND (:end_time IS NULL OR event_time <= :end_time)
        ORDER BY event_time DESC
        LIMIT :limit
        """
    )
    try:
        result = await session.execute(
            statement,
            {
                "machine_id": machine_id,
                "plant_id": plant_id,
                "start_time": start_time,
                "end_time": end_time,
                "limit": limit,
            },
        )
        return [dict(row) for row in result.mappings().all()]
    except SQLAlchemyError:
        # Keep compatibility with existing ORM-managed telemetry and test DBs
        # while the Spark-created event table is not present yet.
        await session.rollback()

    legacy = select(Telemetry).order_by(Telemetry.event_time.desc())
    if machine_id is not None:
        legacy = legacy.where(Telemetry.machine_id == machine_id)
    if plant_id is not None:
        legacy = legacy.join(Machine).where(Machine.plant_id == plant_id)
    if start_time is not None:
        legacy = legacy.where(Telemetry.event_time >= start_time)
    if end_time is not None:
        legacy = legacy.where(Telemetry.event_time <= end_time)
    result = await session.scalars(legacy.limit(limit))
    return list(result)
