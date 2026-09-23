"""Small, deterministic unittest fixtures for run-isolated ML training."""

import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline

from ml.train_models import (
    CATEGORICAL_FEATURES,
    FEATURES,
    LABELS,
    NUMERIC_FEATURES,
    TARGET,
    build_models,
    build_preprocessor,
    evaluate_majority_baseline,
    evaluate_model,
    load_dataset,
    select_best_model,
    split_by_run,
    train_and_evaluate,
)


def small_dataset() -> pd.DataFrame:
    """Return 90 rows across five runs with all classes in every run."""
    records = []
    for run_id in range(5):
        for minute in range(18):
            category = minute % 3
            queue = (1, 6, 11)[category]
            records.append({
                "run_id": run_id, "minute": minute, "queue_count": queue,
                "entry_rate_per_min": 0.4 + category / 5,
                "exit_rate_per_min": 0.4,
                "net_growth_rate_per_min": category / 5,
                "rolling_avg_queue": float(queue),
                "queue_trend": ("FALLING", "STABLE", "RISING")[category],
                "estimated_wait_min": queue / 0.4,
                "current_status": LABELS[category],
                "future_status": LABELS[category],
            })
    return pd.DataFrame(records)


class TestTrainModels(unittest.TestCase):
    """Check preprocessing, fitting, validation, splitting, and selection."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dataset = small_dataset()
        cls.results = train_and_evaluate(cls.dataset)

    def test_exact_features(self) -> None:
        self.assertEqual(FEATURES, [
            "queue_count", "entry_rate_per_min", "exit_rate_per_min",
            "net_growth_rate_per_min", "rolling_avg_queue", "queue_trend",
            "estimated_wait_min", "current_status",
        ])
        self.assertEqual(CATEGORICAL_FEATURES, ["queue_trend", "current_status"])
        self.assertEqual(set(NUMERIC_FEATURES), set(FEATURES) - set(CATEGORICAL_FEATURES))
        for model in self.results["models"].values():
            self.assertEqual(list(model.feature_names_in_), FEATURES)

    def test_minute_is_not_a_model_feature(self) -> None:
        self.assertNotIn("minute", FEATURES)
        self.assertNotIn("minute", NUMERIC_FEATURES)
        without_minute = self.dataset.drop(columns="minute")
        results = train_and_evaluate(without_minute)
        for name, model in results["models"].items():
            self.assertNotIn("minute", model.feature_names_in_)
            np.testing.assert_array_equal(
                model.predict(without_minute[FEATURES]),
                self.results["models"][name].predict(self.dataset[FEATURES]),
            )
            self.assertEqual(results["evaluations"][name]["macro_f1"],
                             self.results["evaluations"][name]["macro_f1"])

    def test_split_has_no_run_overlap(self) -> None:
        train, test = split_by_run(self.dataset)
        self.assertTrue(set(train["run_id"]).isdisjoint(test["run_id"]))
        self.assertEqual(set(train["run_id"]) | set(test["run_id"]), set(self.dataset["run_id"]))

    def test_split_sizes_and_nonempty_rows(self) -> None:
        train, test = split_by_run(self.dataset)
        self.assertEqual((len(train), len(test)), (72, 18))
        self.assertEqual((train["run_id"].nunique(), test["run_id"].nunique()), (4, 1))

    def test_same_random_state_repeats_split(self) -> None:
        first = split_by_run(self.dataset, random_state=42)
        second = split_by_run(self.dataset, random_state=42)
        for left, right in zip(first, second):
            pd.testing.assert_frame_equal(left, right)

    def test_split_uses_run_counts_with_unequal_run_lengths(self) -> None:
        extra = self.dataset[self.dataset["run_id"] == 0]
        dataset = pd.concat([self.dataset, extra, extra], ignore_index=True)
        train, test = split_by_run(dataset)
        self.assertEqual(train["run_id"].nunique(), 4)
        self.assertEqual(test["run_id"].nunique(), 1)
        self.assertTrue(set(train["run_id"]).isdisjoint(test["run_id"]))
        self.assertEqual(len(train) + len(test), len(dataset))

    def test_preprocessing_encodes_categories_and_preserves_numeric_values(self) -> None:
        preprocessor = build_preprocessor()
        transformed = preprocessor.fit_transform(self.dataset[FEATURES])
        dense = transformed.toarray() if hasattr(transformed, "toarray") else transformed
        self.assertEqual(dense.shape, (90, len(NUMERIC_FEATURES) + 6))
        np.testing.assert_allclose(dense[:, :len(NUMERIC_FEATURES)], self.dataset[NUMERIC_FEATURES])
        np.testing.assert_equal(dense[:, len(NUMERIC_FEATURES):].sum(axis=1), 2)

    def test_preprocessing_handles_unseen_categories_without_learning_them(self) -> None:
        preprocessor = build_preprocessor()
        preprocessor.fit(self.dataset[FEATURES])
        held_out = self.dataset[FEATURES].iloc[:1].copy()
        held_out["queue_trend"] = "UNSEEN_TREND"
        held_out["current_status"] = "UNSEEN_STATUS"
        transformed = preprocessor.transform(held_out)
        dense = transformed.toarray() if hasattr(transformed, "toarray") else transformed
        np.testing.assert_equal(dense[:, len(NUMERIC_FEATURES):], 0)
        encoder = preprocessor.named_transformers_["categorical"]
        self.assertNotIn("UNSEEN_TREND", encoder.categories_[0])

    def test_decision_tree_pipeline_fits_and_predicts(self) -> None:
        model = self.results["models"]["Decision Tree"]
        self.assertIsInstance(model, Pipeline)
        predictions = model.predict(self.dataset[FEATURES])
        self.assertEqual(len(predictions), len(self.dataset))
        self.assertEqual(set(predictions), set(LABELS))

    def test_random_forest_pipeline_fits_and_predicts(self) -> None:
        model = self.results["models"]["Random Forest"]
        self.assertIsInstance(model, Pipeline)
        predictions = model.predict(self.dataset[FEATURES])
        self.assertEqual(len(predictions), len(self.dataset))
        self.assertEqual(set(predictions), set(LABELS))

    def test_model_settings_and_independent_preprocessors(self) -> None:
        models = build_models()
        tree = models["Decision Tree"].named_steps["classifier"]
        forest = models["Random Forest"].named_steps["classifier"]
        for classifier in (tree, forest):
            self.assertEqual(classifier.random_state, 42)
            self.assertEqual(classifier.class_weight, "balanced")
        self.assertEqual((tree.max_depth, tree.min_samples_leaf), (8, 5))
        self.assertEqual((forest.n_estimators, forest.max_depth, forest.min_samples_leaf, forest.n_jobs),
                         (200, 12, 3, -1))
        self.assertIsNot(models["Decision Tree"].named_steps["preprocessor"],
                         models["Random Forest"].named_steps["preprocessor"])

    def test_evaluation_metrics_and_report(self) -> None:
        model = self.results["models"]["Decision Tree"]
        metrics = evaluate_model(model, self.dataset[FEATURES], self.dataset[TARGET])
        for field in ("accuracy", "balanced_accuracy", "macro_f1"):
            self.assertIn(field, metrics)
            self.assertGreaterEqual(metrics[field], 0)
            self.assertLessEqual(metrics[field], 1)
        self.assertEqual(list(metrics["classification_report"])[:3], LABELS)

    def test_confusion_matrix_shape_and_label_order(self) -> None:
        metrics = evaluate_majority_baseline(["MEDIUM"] * 3, ["LOW", "MEDIUM", "MEDIUM", "HIGH"])
        self.assertEqual(metrics["confusion_matrix"].shape, (3, 3))
        np.testing.assert_array_equal(metrics["confusion_matrix"], [[0, 1, 0], [0, 2, 0], [0, 1, 0]])

    def test_load_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "dataset.csv"
            self.dataset.to_csv(path, index=False)
            loaded = load_dataset(path)
        pd.testing.assert_frame_equal(loaded, self.dataset)

    def test_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(FileNotFoundError, "Dataset file does not exist"):
                load_dataset(Path(directory) / "absent.csv")

    def test_missing_columns(self) -> None:
        for column in ["run_id", *FEATURES, TARGET]:
            invalid = self.dataset.drop(columns=column)
            with self.subTest(column=column), self.assertRaisesRegex(ValueError, column):
                split_by_run(invalid)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.csv"
            self.dataset.drop(columns="queue_count").to_csv(path, index=False)
            with self.assertRaisesRegex(ValueError, "queue_count"):
                load_dataset(path)

    def test_invalid_target_labels(self) -> None:
        for label in ("UNKNOWN", "low", None):
            invalid = self.dataset.copy()
            invalid.loc[0, TARGET] = label
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, "future_status"):
                split_by_run(invalid)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.csv"
            invalid.to_csv(path, index=False)
            with self.assertRaisesRegex(ValueError, "future_status"):
                load_dataset(path)

    def test_fewer_than_two_runs(self) -> None:
        for invalid in (self.dataset.iloc[:0], self.dataset[self.dataset["run_id"] == 0]):
            with self.assertRaisesRegex(ValueError, "at least 2 unique run_ids"):
                split_by_run(invalid)

    def test_two_runs_can_be_split(self) -> None:
        train, test = split_by_run(self.dataset[self.dataset["run_id"].isin([0, 1])])
        self.assertEqual(train["run_id"].nunique(), 1)
        self.assertEqual(test["run_id"].nunique(), 1)

    def test_selection_prioritizes_macro_f1(self) -> None:
        evaluations = {
            "Decision Tree": {"macro_f1": 0.8, "balanced_accuracy": 0.6},
            "Random Forest": {"macro_f1": 0.7, "balanced_accuracy": 0.9},
        }
        self.assertEqual(select_best_model(evaluations), "Decision Tree")
        evaluations["Random Forest"]["macro_f1"] = 0.81
        self.assertEqual(select_best_model(evaluations), "Random Forest")

    def test_selection_tie_breaks_on_balanced_accuracy(self) -> None:
        evaluations = {
            "Decision Tree": {"macro_f1": 0.8, "balanced_accuracy": 0.9},
            "Random Forest": {"macro_f1": 0.8, "balanced_accuracy": 0.7},
        }
        self.assertEqual(select_best_model(evaluations), "Decision Tree")

    def test_majority_baseline_uses_training_majority(self) -> None:
        metrics = evaluate_majority_baseline(
            ["HIGH", "HIGH", "HIGH", "LOW", "MEDIUM"],
            ["LOW", "LOW", "MEDIUM", "HIGH"],
        )
        self.assertEqual(metrics["majority_class"], "HIGH")
        self.assertEqual(metrics["accuracy"], 0.25)

    def test_training_returns_structured_results(self) -> None:
        self.assertEqual(self.results["train_row_count"], 72)
        self.assertEqual(self.results["test_row_count"], 18)
        self.assertEqual(self.results["train_run_count"], 4)
        self.assertEqual(self.results["test_run_count"], 1)
        self.assertTrue(self.results["train_run_ids"].isdisjoint(self.results["test_run_ids"]))
        self.assertEqual(set(self.results["evaluations"]), {"Decision Tree", "Random Forest"})
        self.assertEqual(self.results["selected_model"], select_best_model(self.results["evaluations"]))


if __name__ == "__main__":
    unittest.main()
