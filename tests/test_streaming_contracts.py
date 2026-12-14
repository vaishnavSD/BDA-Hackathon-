from datetime import datetime, timezone

import numpy as np

from simulator.machine import Machine
from ml_models.inference import score_events
from stream_processing.postgres_sink import prediction_values, telemetry_values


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


def test_prediction_sink_normalizes_event_time_and_keeps_model_provenance():
    values = prediction_values([{
        "event_id": "prediction-1",
        "machine_id": "M001",
        "plant_id": "P01",
        "event_time": "2026-12-13T09:00:00Z",
        "risk_score": 0.041,
        "risk_level": "MEDIUM",
        "recommendation": "Review at the next scheduled inspection.",
        "model_version": "1.0.0",
        "inference_ms": 0.22,
    }])

    assert values == [(
        "prediction-1",
        "M001",
        "P01",
        datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc),
        0.041,
        "MEDIUM",
        "Review at the next scheduled inspection.",
        "1.0.0",
        0.22,
    )]


def test_model_scores_a_batch_with_one_vectorized_inference_call():
    class BatchModel:
        calls = 0

        def predict_proba(self, features):
            self.calls += 1
            assert features.shape == (2, 1)
            return np.array([[0.9, 0.1], [0.97, 0.03]])

    model = BatchModel()
    events = [
        {
            "event_id": "event-1",
            "machine_id": "M001",
            "plant_id": "P01",
            "event_time": datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc),
            "rpm": 1450,
        },
        {
            "event_id": "event-2",
            "machine_id": "M002",
            "plant_id": "P02",
            "event_time": datetime(2026, 12, 13, 9, 1, tzinfo=timezone.utc),
            "rpm": 1520,
        },
    ]

    predictions = score_events(model, events)

    assert model.calls == 1
    assert [prediction["event_id"] for prediction in predictions] == [
        "event-1",
        "event-2",
    ]
    assert [prediction["risk_level"] for prediction in predictions] == ["HIGH", "LOW"]
    assert all(prediction["inference_ms"] >= 0 for prediction in predictions)
