from datetime import datetime, timezone

from simulator.machine import Machine
from stream_processing.postgres_sink import telemetry_values


def test_machine_simulator_emits_stream_contract_fields():
    machine = Machine("M001", "P01", simulate_failure=True)
    reading, _ = machine.generate_reading()

    assert {
        "machine_id", "plant_id", "temperature_c", "vibration_mm_s",
        "rpm", "current_a", "pressure_bar", "health", "status", "timestamp",
    }.issubset(reading)
    assert reading["machine_id"] == "M001"
    assert reading["plant_id"] == "P01"


def test_failure_demo_reaches_fault_state():
    machine = Machine("M001", "P01", simulate_failure=True)
    events = []
    for _ in range(45):
        _, events = machine.generate_reading()

    assert machine.status == "FAULT"
    assert any(event["event"] == "FAULT" for event in events)


def test_postgres_sink_normalizes_event_time_and_preserves_event_id():
    stamp = "2026-12-13T09:00:00Z"
    rows = [{
        "event_id": "event-1",
        "machine_id": "M001",
        "plant_id": "P01",
        "event_time": stamp,
        "temperature_c": 82.5,
        "vibration_mm_s": 4.2,
        "rpm": 1400,
        "current_a": 9.5,
        "pressure_bar": 5.1,
        "health": 78.0,
        "status": "RUNNING",
    }]

    values = telemetry_values(rows)

    assert len(values) == 1
    assert values[0][0] == "event-1"
    assert values[0][3] == datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
    assert values[0][4:10] == (82.5, 4.2, 1400, 9.5, 5.1, 78.0)
