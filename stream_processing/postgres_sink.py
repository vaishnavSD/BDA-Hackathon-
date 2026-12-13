"""PostgreSQL reference-data lookup and idempotent streaming sink.

The streaming service owns a compact append-oriented serving table. It is
separate from the ORM-managed application tables so the event contract can
evolve without silently changing the application's migration history.
"""
from __future__ import annotations

import os
from contextlib import contextmanager
from datetime import datetime
from typing import Iterable

import psycopg2
from psycopg2.extras import execute_batch


def connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "factorypulse"),
        user=os.getenv("POSTGRES_USER", "factorypulse"),
        password=os.getenv("POSTGRES_PASSWORD", "factorypulse_local_only"),
        connect_timeout=5,
    )


@contextmanager
def cursor():
    conn = connection()
    try:
        with conn:
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


def ensure_telemetry_table() -> None:
    """Create the streaming serving table and index if they do not exist."""
    with cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS factorypulse_telemetry_events (
                event_id TEXT PRIMARY KEY,
                machine_id TEXT NOT NULL,
                plant_id TEXT NOT NULL,
                event_time TIMESTAMPTZ NOT NULL,
                temperature_c DOUBLE PRECISION,
                vibration_mm_s DOUBLE PRECISION,
                rpm INTEGER,
                current_a DOUBLE PRECISION,
                pressure_bar DOUBLE PRECISION,
                health DOUBLE PRECISION,
                status TEXT,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS ix_factorypulse_telemetry_machine_time
            ON factorypulse_telemetry_events (machine_id, event_time DESC)
            """
        )


def load_machine_reference() -> dict[str, str]:
    """Read the authoritative machine-to-plant mapping from PostgreSQL."""
    with cursor() as cur:
        cur.execute("SELECT machine_id, plant_id FROM machines")
        return {machine_id: plant_id for machine_id, plant_id in cur.fetchall()}


def telemetry_values(rows: Iterable[dict]) -> list[tuple]:
    """Normalize Spark rows into the stable PostgreSQL insert contract."""
    values = []
    for row in rows:
        event_time = row.get("event_time")
        if isinstance(event_time, str):
            event_time = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
        values.append(
            (
                row["event_id"], row["machine_id"], row["plant_id"], event_time,
                row.get("temperature_c"), row.get("vibration_mm_s"), row.get("rpm"),
                row.get("current_a"), row.get("pressure_bar"), row.get("health"),
                row.get("status"),
            )
        )
    return values


def upsert_telemetry(rows: Iterable[dict]) -> int:
    """Idempotently persist one Spark micro-batch by stable event_id."""
    values = telemetry_values(rows)
    if not values:
        return 0

    with cursor() as cur:
        execute_batch(
            cur,
            """
            INSERT INTO factorypulse_telemetry_events (
                event_id, machine_id, plant_id, event_time, temperature_c,
                vibration_mm_s, rpm, current_a, pressure_bar, health, status
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            values,
            page_size=500,
        )
    return len(values)
