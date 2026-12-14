"""Train and evaluate a failure-risk model from the labeled AI4I dataset."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

FEATURES = ["rpm"]
MODEL_VERSION = "1.0.0"


def load_labeled_rows(path):
    features = []
    labels = []
    with Path(path).open(newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        required = {"Rotational speed [rpm]", "Machine failure"}
        missing = required.difference(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Dataset is missing required columns: {sorted(missing)}")
        for line_number, row in enumerate(reader, start=2):
            try:
                rpm = float(row["Rotational speed [rpm]"])
                failure = int(row["Machine failure"])
            except (TypeError, ValueError) as error:
                raise ValueError(f"Invalid training row at line {line_number}") from error
            if failure not in (0, 1):
                raise ValueError(f"Invalid machine failure label at line {line_number}")
            features.append([rpm])
            labels.append(failure)
    if not features or len(set(labels)) != 2:
        raise ValueError("Training data must contain records from both failure classes.")
    return np.asarray(features, dtype=float), np.asarray(labels, dtype=int)


def train(input_path, output_dir):
    features, labels = load_labeled_rows(input_path)
    train_x, test_x, train_y, test_y = train_test_split(
        features,
        labels,
        test_size=0.2,
        random_state=42,
        stratify=labels,
    )
    model = make_pipeline(
        StandardScaler(),
        LogisticRegression(
            max_iter=1000,
            random_state=42,
        ),
    )
    model.fit(train_x, train_y)
    probabilities = model.predict_proba(test_x)[:, 1]
    metrics = {
        "model_version": MODEL_VERSION,
        "dataset_path": str(Path(input_path).resolve()),
        "dataset_sha256": hashlib.sha256(Path(input_path).read_bytes()).hexdigest(),
        "records": int(len(labels)),
        "features": FEATURES,
        "failure_prevalence": float(labels.mean()),
        "roc_auc": float(roc_auc_score(test_y, probabilities)),
        "average_precision": float(average_precision_score(test_y, probabilities)),
        "review_threshold": 0.04,
        "classification_report": classification_report(
            test_y,
            probabilities >= 0.04,
            output_dict=True,
            zero_division=0,
        ),
    }

    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    artifact_path = output / "factorypulse_logistic_v1.joblib"
    joblib.dump(model, artifact_path)
    (output / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    (output / "model_card.json").write_text(
        json.dumps(
            {
                "version": MODEL_VERSION,
                "algorithm": "StandardScaler + class-weighted LogisticRegression",
                "features": FEATURES,
                "label": "AI4I Machine failure",
                "training_data": "AI4I 2020 labeled records supplied by the operator",
                "inference_mapping": {
                    "rpm": "AI4I Rotational speed [rpm], matched to live telemetry rpm",
                },
                "limitations": [
                    "The live model uses RPM only; other AI4I sensors have no equivalent in the live event contract.",
                    "AI4I is a public benchmark, not a substitute for plant-specific validation.",
                    "Thresholds and recommendations require review by a qualified maintenance operator.",
                ],
                "metrics": metrics,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        default=os.getenv("AI4I_DATASET", "batch/data/raw/ai4i2020.csv"),
    )
    parser.add_argument(
        "--output-dir",
        default=os.getenv("MODEL_DIR", "ml_models/artifacts"),
    )
    args = parser.parse_args()
    metrics = train(args.input, args.output_dir)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
