"""Export a full-data deployment pipeline while preserving holdout metrics."""

import io
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
import sklearn
from sklearn.pipeline import Pipeline

from data.generate_ml_dataset import DEFAULT_PREDICTION_HORIZON
from ml.train_models import (
    DEFAULT_DATASET_PATH,
    FEATURES,
    LABELS,
    TARGET,
    build_models,
    load_dataset,
    train_and_evaluate,
    validate_dataset,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MODEL_DIR = Path(__file__).resolve().parent / "models"
MODEL_FILENAME = "queue_status_model.joblib"
METADATA_FILENAME = "queue_status_model_metadata.json"


def train_deployment_model(
    dataset: pd.DataFrame, selected_model: str, random_state: int = 42
) -> Pipeline:
    """Build a fresh selected pipeline and fit every available dataset row."""
    validate_dataset(dataset)
    models = build_models(random_state=random_state)
    if not isinstance(selected_model, str) or selected_model not in models:
        raise ValueError(f"Selected model cannot be determined: {selected_model!r}")
    model = models[selected_model]
    model.fit(dataset[FEATURES], dataset[TARGET])
    return model


def save_model_artifact(
    model: Pipeline, output_path: str | Path = DEFAULT_MODEL_DIR / MODEL_FILENAME
) -> Path:
    """Serialize the complete pipeline before writing the model artifact."""
    path = Path(output_path)
    buffer = io.BytesIO()
    try:
        joblib.dump(model, buffer, compress=3)
    except Exception as error:
        raise ValueError("Could not serialize model artifact with joblib") from error
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(buffer.getvalue())
    except OSError as error:
        raise OSError(f"Could not write model artifact: {path}") from error
    return path


def save_metadata(
    metadata: Mapping[str, Any],
    output_path: str | Path = DEFAULT_MODEL_DIR / METADATA_FILENAME,
) -> Path:
    """Save metadata as valid JSON, rejecting non-finite numeric values."""
    try:
        text = json.dumps(dict(metadata), indent=2, allow_nan=False) + "\n"
    except (TypeError, ValueError) as error:
        raise ValueError("Could not serialize model metadata as valid JSON") from error
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _dataset_reference(dataset_path: str | Path) -> str:
    """Use a project-relative path, or just the filename for external datasets."""
    path = Path(dataset_path).resolve()
    try:
        return path.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return path.name


def export_model(
    dataset_path: str | Path = DEFAULT_DATASET_PATH,
    output_dir: str | Path = DEFAULT_MODEL_DIR,
    random_state: int = 42,
) -> dict[str, Any]:
    """Evaluate, select, refit on all data, and save the pipeline and metadata.

    The input must use the project's ten-minute prediction horizon. Official
    metrics come only from the run-based holdout evaluation, never the refit.
    """
    dataset = load_dataset(dataset_path)
    evaluation = train_and_evaluate(dataset, random_state=random_state)
    selected_model = evaluation.get("selected_model")
    if not isinstance(selected_model, str) or not selected_model:
        raise ValueError("Selected model cannot be determined from evaluation")
    metrics = evaluation.get("evaluations", {}).get(selected_model)
    if metrics is None:
        raise ValueError("Selected model cannot be determined from held-out evaluations")
    try:
        held_out_metrics = {
            f"held_out_{name}": float(metrics[name])
            for name in ("accuracy", "balanced_accuracy", "macro_f1")
        }
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("Selected model is missing valid held-out metrics") from error

    model = train_deployment_model(dataset, selected_model, random_state=random_state)
    metadata = {
        "selected_model": selected_model,
        "prediction_horizon_minutes": DEFAULT_PREDICTION_HORIZON,
        "training_rows": len(dataset),
        "feature_columns": list(FEATURES),
        "target_column": TARGET,
        "class_labels": list(LABELS),
        **held_out_metrics,
        "dataset_path": _dataset_reference(dataset_path),
        "sklearn_version": sklearn.__version__,
    }
    output_dir = Path(output_dir)
    model_path = save_model_artifact(model, output_dir / MODEL_FILENAME)
    metadata_path = save_metadata(metadata, output_dir / METADATA_FILENAME)
    return {
        "model": model,
        "metadata": metadata,
        "model_path": model_path,
        "metadata_path": metadata_path,
        "evaluation": evaluation,
    }


def main() -> None:
    """Export default artifacts and report only preserved holdout performance."""
    result = export_model()
    metadata = result["metadata"]
    print(f"Selected model: {metadata['selected_model']}")
    print(f"Deployment training rows: {metadata['training_rows']}")
    print(f"Held-out accuracy: {metadata['held_out_accuracy']:.4f}")
    print(f"Held-out balanced accuracy: {metadata['held_out_balanced_accuracy']:.4f}")
    print(f"Held-out macro F1: {metadata['held_out_macro_f1']:.4f}")
    print(f"Saved model path: {result['model_path']}")
    print(f"Saved metadata path: {result['metadata_path']}")


if __name__ == "__main__":
    main()
