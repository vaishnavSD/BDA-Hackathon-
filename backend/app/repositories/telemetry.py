from datetime import datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def list_live_metrics(
    session: AsyncSession,
    *,
    machine_id: str | None,
    plant_id: str | None,
    start_time: datetime | None,
    end_time: datetime | None,
    limit: int,
) -> list[dict]:
    """Read the idempotent event table populated by Spark Structured Streaming."""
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
