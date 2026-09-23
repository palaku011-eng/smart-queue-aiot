"""Train future queue-status classifiers using a holdout of entire runs."""

from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (
    accuracy_score,
    balanced_accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
)
from sklearn.model_selection import GroupShuffleSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder
from sklearn.tree import DecisionTreeClassifier


DEFAULT_DATASET_PATH = (
    Path(__file__).resolve().parents[1] / "data" / "synthetic" / "ml_queue_dataset.csv"
)
LABELS = ["LOW", "MEDIUM", "HIGH"]
TARGET = "future_status"
FEATURES = [
    "queue_count", "entry_rate_per_min", "exit_rate_per_min",
    "net_growth_rate_per_min", "rolling_avg_queue", "queue_trend",
    "estimated_wait_min", "current_status", "minute",
]
CATEGORICAL_FEATURES = ["queue_trend", "current_status"]
NUMERIC_FEATURES = [field for field in FEATURES if field not in CATEGORICAL_FEATURES]


def validate_dataset(dataset: pd.DataFrame) -> None:
    """Reject incomplete schemas, invalid targets, and insufficient run groups."""
    required = ["run_id", *FEATURES, TARGET]
    missing = [column for column in required if column not in dataset.columns]
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(missing)}")
    invalid = dataset.loc[~dataset[TARGET].isin(LABELS), TARGET]
    if not invalid.empty:
        raise ValueError(f"Unexpected future_status labels: {invalid.unique().tolist()}")
    if dataset["run_id"].isna().any():
        raise ValueError("run_id must not contain missing values")
    if dataset["run_id"].nunique() < 2:
        raise ValueError("Dataset must contain at least 2 unique run_ids")


def load_dataset(path: str | Path = DEFAULT_DATASET_PATH) -> pd.DataFrame:
    """Load and validate a dataset without changing its values."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Dataset file does not exist: {path}")
    try:
        dataset = pd.read_csv(path)
    except pd.errors.EmptyDataError as error:
        raise ValueError("Dataset is empty and missing required columns") from error
    validate_dataset(dataset)
    return dataset


def split_by_run(
    dataset: pd.DataFrame, random_state: int = 42
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Hold out 20% of unique runs (rounded up), retaining the rest for training."""
    validate_dataset(dataset)
    splitter = GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=random_state)
    train_indices, test_indices = next(splitter.split(dataset, groups=dataset["run_id"]))
    train, test = dataset.iloc[train_indices].copy(), dataset.iloc[test_indices].copy()
    train_runs, test_runs = set(train["run_id"]), set(test["run_id"])
    if not train_runs.isdisjoint(test_runs):
        raise ValueError("Training and test run_ids overlap")
    assert train_runs.isdisjoint(test_runs), "Training and test runs must not overlap"
    return train, test


def build_preprocessor() -> ColumnTransformer:
    """Pass numeric values through and encode categories learned during fitting."""
    return ColumnTransformer([
        ("numeric", "passthrough", NUMERIC_FEATURES),
        ("categorical", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL_FEATURES),
    ], remainder="drop")


def build_models(random_state: int = 42) -> dict[str, Pipeline]:
    """Create independent preprocessing pipelines for both requested models."""
    classifiers = {
        "Decision Tree": DecisionTreeClassifier(
            random_state=random_state, class_weight="balanced",
            max_depth=8, min_samples_leaf=5,
        ),
        "Random Forest": RandomForestClassifier(
            random_state=random_state, class_weight="balanced", n_estimators=200,
            max_depth=12, min_samples_leaf=3, n_jobs=-1,
        ),
    }
    return {
        name: Pipeline([("preprocessor", build_preprocessor()), ("classifier", classifier)])
        for name, classifier in classifiers.items()
    }


def _score_predictions(y_true: Sequence[str], y_pred: Sequence[str]) -> dict[str, Any]:
    """Calculate metrics and reports using a fixed LOW/MEDIUM/HIGH label order."""
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y_true, y_pred)),
        "macro_f1": float(f1_score(y_true, y_pred, labels=LABELS, average="macro", zero_division=0)),
        "classification_report": classification_report(
            y_true, y_pred, labels=LABELS, output_dict=True, zero_division=0,
        ),
        "classification_report_text": classification_report(
            y_true, y_pred, labels=LABELS, digits=4, zero_division=0,
        ),
        "confusion_matrix": confusion_matrix(y_true, y_pred, labels=LABELS),
    }


def evaluate_model(model: Pipeline, features: pd.DataFrame, target: pd.Series) -> dict[str, Any]:
    """Evaluate a fitted model on the supplied held-out features and targets."""
    return _score_predictions(target, model.predict(features))


def evaluate_majority_baseline(
    training_target: Sequence[str], test_target: Sequence[str]
) -> dict[str, Any]:
    """Predict the training majority; ties follow LOW/MEDIUM/HIGH order."""
    if len(training_target) == 0 or len(test_target) == 0:
        raise ValueError("Baseline requires non-empty training and test targets")
    counts = Counter(training_target)
    majority_class = max(LABELS, key=lambda label: counts[label])
    return {
        "majority_class": majority_class,
        **_score_predictions(test_target, [majority_class] * len(test_target)),
    }


def select_best_model(evaluations: Mapping[str, Mapping[str, Any]]) -> str:
    """Select by macro F1 first, then balanced accuracy on exact ties."""
    if not evaluations:
        raise ValueError("At least one model evaluation is required")
    return max(evaluations, key=lambda name: (
        evaluations[name]["macro_f1"], evaluations[name]["balanced_accuracy"],
    ))


def train_and_evaluate(
    dataset: pd.DataFrame | None = None, random_state: int = 42
) -> dict[str, Any]:
    """Return fitted pipelines, holdout metrics, and split details; save nothing."""
    if dataset is None:
        dataset = load_dataset()
    train, test = split_by_run(dataset, random_state=random_state)
    train_features, test_features = train[FEATURES], test[FEATURES]
    models = build_models(random_state=random_state)
    evaluations = {}
    for name, model in models.items():
        model.fit(train_features, train[TARGET])
        evaluations[name] = evaluate_model(model, test_features, test[TARGET])
    return {
        "train_row_count": len(train),
        "test_row_count": len(test),
        "train_run_ids": set(train["run_id"]),
        "test_run_ids": set(test["run_id"]),
        "train_run_count": train["run_id"].nunique(),
        "test_run_count": test["run_id"].nunique(),
        "baseline": evaluate_majority_baseline(train[TARGET], test[TARGET]),
        "models": models,
        "evaluations": evaluations,
        "selected_model": select_best_model(evaluations),
    }


def main() -> None:
    """Print split sizes, model comparisons, and ordered classification details."""
    results = train_and_evaluate()
    print(f"Train rows: {results['train_row_count']}")
    print(f"Test rows: {results['test_row_count']}")
    print(f"Train runs: {results['train_run_count']}")
    print(f"Test runs: {results['test_run_count']}")
    print(f"Training majority class: {results['baseline']['majority_class']}")
    print(f"\n{'Model':<22} {'Accuracy':>10} {'Balanced Acc':>14} {'Macro F1':>10}")
    comparison = {"Majority Baseline": results["baseline"], **results["evaluations"]}
    for name, metrics in comparison.items():
        print(f"{name:<22} {metrics['accuracy']:>10.4f} "
              f"{metrics['balanced_accuracy']:>14.4f} {metrics['macro_f1']:>10.4f}")
    for name, metrics in results["evaluations"].items():
        print(f"\n{name} classification report:")
        print(metrics["classification_report_text"])
        print("Confusion matrix (rows: actual; columns: predicted):")
        print(pd.DataFrame(metrics["confusion_matrix"], index=LABELS, columns=LABELS).to_string())
    print(f"\nSelected model: {results['selected_model']}")


if __name__ == "__main__":
    main()
