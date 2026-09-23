"""Load a deployment pipeline once and predict from current queue analytics."""

import json
import math
from collections.abc import Mapping
from numbers import Integral, Real
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from sklearn.pipeline import Pipeline

from data.generate_ml_dataset import DEFAULT_PREDICTION_HORIZON
from ml.export_model import DEFAULT_MODEL_DIR, METADATA_FILENAME, MODEL_FILENAME
from ml.train_models import FEATURES, LABELS, TARGET


DEFAULT_MODEL_PATH = DEFAULT_MODEL_DIR / MODEL_FILENAME
DEFAULT_METADATA_PATH = DEFAULT_MODEL_DIR / METADATA_FILENAME
TRENDS = ("RISING", "STABLE", "FALLING")


def validate_snapshot(snapshot: Mapping[str, Any]) -> None:
    """Require exactly the raw features, with valid finite values and labels."""
    if not isinstance(snapshot, Mapping):
        raise TypeError("Snapshot must be a mapping of feature names to values")
    missing = [field for field in FEATURES if field not in snapshot]
    extra = [field for field in snapshot if field not in FEATURES]
    if missing:
        raise ValueError(f"Missing required features: {missing}")
    if extra:
        raise ValueError(f"Unexpected input features: {extra}")
    for field in ("minute", "queue_count"):
        value = snapshot[field]
        if isinstance(value, bool) or not isinstance(value, Integral):
            raise TypeError(f"{field} must be a non-negative integer")
        if value < 0:
            raise ValueError(f"{field} must be non-negative")
    for field in (
        "entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
        "rolling_avg_queue", "estimated_wait_min",
    ):
        value = snapshot[field]
        if isinstance(value, bool) or not isinstance(value, Real):
            raise TypeError(f"{field} must be a finite numeric value")
        try:
            finite = math.isfinite(value)
        except OverflowError:
            finite = False
        if not finite:
            raise ValueError(f"{field} must be finite")
        if field != "net_growth_rate_per_min" and value < 0:
            raise ValueError(f"{field} must be non-negative")
    for field, allowed in (("queue_trend", TRENDS), ("current_status", LABELS)):
        if not isinstance(snapshot[field], str) or snapshot[field] not in allowed:
            raise ValueError(f"{field} must be one of {', '.join(allowed)}")


class QueuePredictor:
    """Cache a saved pipeline and validated metadata for repeated predictions."""

    def __init__(
        self,
        model_path: str | Path = DEFAULT_MODEL_PATH,
        metadata_path: str | Path = DEFAULT_METADATA_PATH,
    ) -> None:
        """Load trusted local artifacts once; no model training is performed."""
        model_path, metadata_path = Path(model_path), Path(metadata_path)
        if not model_path.is_file():
            raise FileNotFoundError(f"Model artifact is missing: {model_path}")
        if not metadata_path.is_file():
            raise FileNotFoundError(f"Metadata file is missing: {metadata_path}")
        try:
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        except (ValueError, OSError) as error:
            raise ValueError("Could not read metadata as valid JSON") from error
        if not isinstance(metadata, dict):
            raise ValueError("Incompatible metadata schema: expected a JSON object")
        for field, expected in (
            ("feature_columns", FEATURES), ("class_labels", LABELS), ("target_column", TARGET),
        ):
            if metadata.get(field) != expected:
                raise ValueError(f"Incompatible metadata schema: {field} does not match expected schema")
        horizon = metadata.get("prediction_horizon_minutes")
        if type(horizon) is not int or horizon != DEFAULT_PREDICTION_HORIZON:
            raise ValueError("Incompatible metadata schema: prediction_horizon_minutes must be 10")
        try:
            model = joblib.load(model_path)
        except Exception as error:
            raise ValueError("Could not load model artifact with joblib") from error
        if not isinstance(model, Pipeline) or not callable(getattr(model, "predict", None)):
            raise ValueError("Model artifact must contain a prediction-capable sklearn Pipeline")
        if hasattr(model, "feature_names_in_") and list(model.feature_names_in_) != FEATURES:
            raise ValueError("Model feature columns do not match the expected schema")
        self._model = model
        self._prediction_horizon = horizon
        self._metadata = metadata

    def predict(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        """Predict future status from raw analytics without recomputing features."""
        validate_snapshot(snapshot)
        frame = pd.DataFrame([dict(snapshot)], columns=FEATURES)
        predictions = self._model.predict(frame)
        if len(predictions) != 1 or not isinstance(predictions[0], str) or predictions[0] not in LABELS:
            raise ValueError("Prediction returned an unexpected class; expected LOW, MEDIUM, or HIGH")
        probabilities = None
        if callable(getattr(self._model, "predict_proba", None)):
            classes = list(getattr(self._model, "classes_", []))
            if (not classes or any(not isinstance(label, str) or label not in LABELS for label in classes)
                    or len(set(classes)) != len(classes)):
                raise ValueError("Model classes_ must contain distinct LOW/MEDIUM/HIGH labels")
            values = self._model.predict_proba(frame)
            if len(values) != 1 or len(values[0]) != len(classes):
                raise ValueError("Prediction probabilities do not match model classes_")
            probabilities = dict.fromkeys(LABELS, 0.0)
            for label, value in zip(classes, values[0]):
                probability = float(value)
                if not math.isfinite(probability) or not 0 <= probability <= 1:
                    raise ValueError("Prediction probabilities must be finite values between 0 and 1")
                probabilities[label] = probability
            if not math.isclose(sum(probabilities.values()), 1.0, rel_tol=1e-6, abs_tol=1e-6):
                raise ValueError("Prediction probabilities must sum to 1")
        return {
            "predicted_status": str(predictions[0]),
            "prediction_horizon_minutes": self._prediction_horizon,
            "probabilities": probabilities,
        }


def main() -> None:
    """Predict one demonstration snapshot using the saved deployment model."""
    snapshot = {
        "minute": 45, "queue_count": 7, "entry_rate_per_min": 1.4,
        "exit_rate_per_min": 0.6, "net_growth_rate_per_min": 0.8,
        "rolling_avg_queue": 6.2, "queue_trend": "RISING",
        "estimated_wait_min": 11.7, "current_status": "MEDIUM",
    }
    result = QueuePredictor().predict(snapshot)
    print(f"Predicted future status: {result['predicted_status']}")
    print(f"Prediction horizon: {result['prediction_horizon_minutes']} minutes")
    for label in LABELS:
        probability = result["probabilities"][label] if result["probabilities"] is not None else None
        value = f"{probability:.6f}" if probability is not None else "unavailable"
        print(f"{label} probability: {value}")


if __name__ == "__main__":
    main()
