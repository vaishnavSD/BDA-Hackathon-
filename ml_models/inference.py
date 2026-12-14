"""Shared model-loading and single-event scoring interface."""
import time
from pathlib import Path

import joblib
import numpy as np

MODEL_VERSION = "1.0.0"


def load_model(path):
    model_path = Path(path)
    if not model_path.is_file():
        raise FileNotFoundError(f"Predictive model artifact not found: {model_path}")
    return joblib.load(model_path)


def score_events(model, events):
    if not events:
        return []

    features = np.asarray([[float(event["rpm"])] for event in events], dtype=float)
    started = time.perf_counter_ns()
    risks = model.predict_proba(features)[:, 1]
    inference_ms = (time.perf_counter_ns() - started) / 1_000_000
    recommendations = {
        "HIGH": "Review the machine promptly and verify rotational-speed trends.",
        "MEDIUM": "Review at the next scheduled inspection and monitor rotational speed.",
        "LOW": "Continue routine monitoring; no immediate maintenance action is indicated.",
    }
    predictions = []
    for event, risk in zip(events, risks):
        risk = float(risk)
        risk_level = "HIGH" if risk >= 0.05 else "MEDIUM" if risk >= 0.04 else "LOW"
        predictions.append({
            "event_id": event["event_id"],
            "machine_id": event["machine_id"],
            "plant_id": event["plant_id"],
            "event_time": event["event_time"].isoformat()
            if hasattr(event["event_time"], "isoformat")
            else event["event_time"],
            "risk_score": round(risk, 6),
            "risk_level": risk_level,
            "recommendation": recommendations[risk_level],
            "model_version": MODEL_VERSION,
            "inference_ms": round(inference_ms, 4),
        })
    return predictions


def score_event(model, event):
    return score_events(model, [event])[0]
