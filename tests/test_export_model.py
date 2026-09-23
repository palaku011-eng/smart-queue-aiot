"""Tests for deployment refitting and complete, portable model artifacts."""

import json
import tempfile
import unittest
from pathlib import Path, PureWindowsPath
from unittest.mock import patch

import joblib
import pandas as pd
import sklearn
from sklearn.pipeline import Pipeline

from data.generate_ml_dataset import generate_dataset
from ml.export_model import (
    _dataset_reference,
    export_model,
    save_metadata,
    save_model_artifact,
    train_deployment_model,
)
from ml.train_models import DEFAULT_DATASET_PATH, FEATURES, LABELS, TARGET, train_and_evaluate


class TestExportModel(unittest.TestCase):
    """Exercise real evaluation and export using a small temporary CSV."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.directory.cleanup)
        cls.root = Path(cls.directory.name)
        cls.dataset_path = cls.root / "small_dataset.csv"
        cls.dataset = pd.DataFrame(generate_dataset(num_runs=5))
        cls.dataset.to_csv(cls.dataset_path, index=False)
        cls.result = export_model(cls.dataset_path, cls.root / "models")
        cls.metadata = cls.result["metadata"]

    def test_deployment_pipeline_is_trained(self) -> None:
        model = self.result["model"]
        self.assertIsInstance(model, Pipeline)
        self.assertIn("preprocessor", model.named_steps)
        self.assertIn("classifier", model.named_steps)
        self.assertEqual(set(model.classes_), set(LABELS))

    def test_deployment_pipeline_predicts_raw_features(self) -> None:
        predictions = self.result["model"].predict(self.dataset[FEATURES].iloc[:10])
        self.assertEqual(len(predictions), 10)
        self.assertTrue(set(predictions).issubset(LABELS))

    def test_deployment_is_fresh_and_holdout_pipeline_is_unchanged(self) -> None:
        evaluation = self.result["evaluation"]
        selected = self.metadata["selected_model"]
        held_out_model = evaluation["models"][selected]
        deployment = self.result["model"]
        self.assertIsNot(deployment, held_out_model)
        self.assertIsNot(deployment.named_steps["preprocessor"], held_out_model.named_steps["preprocessor"])
        self.assertIsNot(deployment.named_steps["classifier"], held_out_model.named_steps["classifier"])
        self.assertLess(evaluation["train_row_count"], self.metadata["training_rows"])

    def test_refit_uses_all_rows(self) -> None:
        model = train_deployment_model(self.dataset, "Decision Tree")
        self.assertEqual(model.named_steps["classifier"].tree_.n_node_samples[0], len(self.dataset))

    def test_model_artifact_created(self) -> None:
        self.assertTrue(self.result["model_path"].is_file())
        self.assertGreater(self.result["model_path"].stat().st_size, 0)

    def test_loaded_model_predicts_identically(self) -> None:
        loaded = joblib.load(self.result["model_path"])
        self.assertIsInstance(loaded, Pipeline)
        self.assertEqual(
            loaded.predict(self.dataset[FEATURES]).tolist(),
            self.result["model"].predict(self.dataset[FEATURES]).tolist(),
        )
        self.assertEqual(loaded.named_steps["preprocessor"].named_transformers_["categorical"].handle_unknown,
                         "ignore")

    def test_metadata_json_created(self) -> None:
        self.assertTrue(self.result["metadata_path"].is_file())
        saved = json.loads(self.result["metadata_path"].read_text(encoding="utf-8"))
        self.assertEqual(saved, self.metadata)

    def test_metadata_required_fields(self) -> None:
        required = {
            "selected_model", "prediction_horizon_minutes", "training_rows",
            "feature_columns", "target_column", "class_labels", "held_out_accuracy",
            "held_out_balanced_accuracy", "held_out_macro_f1", "dataset_path", "sklearn_version",
        }
        self.assertTrue(required.issubset(self.metadata))
        self.assertEqual(self.metadata["prediction_horizon_minutes"], 10)
        self.assertEqual(self.metadata["target_column"], TARGET)
        self.assertEqual(self.metadata["sklearn_version"], sklearn.__version__)

    def test_feature_order_preserved(self) -> None:
        self.assertEqual(self.metadata["feature_columns"], FEATURES)
        self.assertEqual(list(self.result["model"].feature_names_in_), FEATURES)
        self.assertNotIn("minute", self.metadata["feature_columns"])
        self.assertNotIn("minute", self.result["model"].feature_names_in_)

    def test_class_label_order(self) -> None:
        self.assertEqual(self.metadata["class_labels"], ["LOW", "MEDIUM", "HIGH"])

    def test_training_row_count(self) -> None:
        self.assertEqual(self.metadata["training_rows"], 550)

    def test_selected_model_recorded(self) -> None:
        self.assertEqual(self.metadata["selected_model"], self.result["evaluation"]["selected_model"])

    def test_held_out_metrics_preserved(self) -> None:
        metrics = self.result["evaluation"]["evaluations"][self.metadata["selected_model"]]
        for name in ("accuracy", "balanced_accuracy", "macro_f1"):
            self.assertEqual(self.metadata[f"held_out_{name}"], metrics[name])

    def test_metadata_has_no_absolute_machine_paths(self) -> None:
        self.assertEqual(self.metadata["dataset_path"], self.dataset_path.name)
        self.assertNotIn(str(self.root), json.dumps(self.metadata))
        for value in self.metadata.values():
            if isinstance(value, str):
                self.assertFalse(Path(value).is_absolute())
                self.assertFalse(PureWindowsPath(value).is_absolute())
        self.assertEqual(_dataset_reference(DEFAULT_DATASET_PATH), "data/synthetic/ml_queue_dataset.csv")

    def test_missing_dataset(self) -> None:
        with self.assertRaisesRegex(FileNotFoundError, "Dataset file does not exist"):
            export_model(self.root / "missing.csv", self.root / "unused")

    def test_invalid_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.csv"
            self.dataset.drop(columns="queue_count").to_csv(path, index=False)
            with self.assertRaisesRegex(ValueError, "queue_count"):
                export_model(path, Path(directory) / "models")
        with self.assertRaisesRegex(ValueError, "queue_count"):
            train_deployment_model(self.dataset.drop(columns="queue_count"), "Decision Tree")

    def test_unknown_selected_model(self) -> None:
        for name in (None, "", "Unknown model"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "Selected model"):
                train_deployment_model(self.dataset, name)

    def test_missing_selection_in_evaluation(self) -> None:
        with patch("ml.export_model.train_and_evaluate", return_value={}):
            with self.assertRaisesRegex(ValueError, "Selected model"):
                export_model(self.dataset_path, self.root / "unused")

    def test_export_preserves_evaluation_metrics_without_reevaluation(self) -> None:
        evaluation = {
            "selected_model": "Decision Tree",
            "evaluations": {"Decision Tree": {
                "accuracy": 0.41, "balanced_accuracy": 0.42, "macro_f1": 0.43,
            }},
        }
        with tempfile.TemporaryDirectory() as directory:
            with patch("ml.export_model.train_and_evaluate", return_value=evaluation) as evaluate:
                result = export_model(self.dataset_path, directory)
        evaluate.assert_called_once()
        self.assertEqual(result["metadata"]["held_out_accuracy"], 0.41)
        self.assertEqual(result["metadata"]["held_out_balanced_accuracy"], 0.42)
        self.assertEqual(result["metadata"]["held_out_macro_f1"], 0.43)
        self.assertEqual(result["metadata"]["selected_model"], "Decision Tree")

    def test_serialization_failure_is_clear_and_preserves_existing_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "model.joblib"
            path.write_bytes(b"previous artifact")
            with patch("ml.export_model.joblib.dump", side_effect=TypeError("cannot pickle")):
                with self.assertRaisesRegex(ValueError, "Could not serialize model artifact"):
                    save_model_artifact(self.result["model"], path)
            self.assertEqual(path.read_bytes(), b"previous artifact")

    def test_save_metadata_rejects_invalid_json_numbers(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "metadata.json"
            with self.assertRaisesRegex(ValueError, "valid JSON"):
                save_metadata({"metric": float("nan")}, path)
            self.assertFalse(path.exists())


if __name__ == "__main__":
    unittest.main()
