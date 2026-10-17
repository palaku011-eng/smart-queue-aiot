"""Validate prediction inputs and artifact handling using lightweight pipelines."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import joblib
from sklearn.base import BaseEstimator, ClassifierMixin
from sklearn.pipeline import Pipeline

from ml.predict import QueuePredictor, validate_snapshot
from ml.train_models import FEATURES, LABELS, TARGET


class FakeClassifier(ClassifierMixin, BaseEstimator):
    """A fitted, serializable classifier without probability support."""

    def __init__(self, predicted_status="HIGH"):
        self.predicted_status = predicted_status

    def fit(self, X=None, y=None):
        self.classes_ = ["HIGH", "LOW", "MEDIUM"]
        return self

    def predict(self, X):
        self.last_input_ = X.copy()
        return [self.predicted_status] * len(X)


class ProbabilityClassifier(FakeClassifier):
    """Return probabilities in a deliberately different order from output keys."""

    def predict_proba(self, X):
        return [[0.7, 0.1, 0.2] for _ in range(len(X))]


class TestPredict(unittest.TestCase):
    """Exercise snapshots and cached artifacts without the production model."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.model_path = self.root / "model.joblib"
        self.metadata_path = self.root / "metadata.json"
        self.metadata = {
            "feature_columns": list(FEATURES), "class_labels": list(LABELS),
            "target_column": TARGET, "prediction_horizon_minutes": 10,
        }
        self.snapshot = {
            "queue_count": 7, "entry_rate_per_min": 1.4,
            "exit_rate_per_min": 0.6, "net_growth_rate_per_min": 0.8,
            "rolling_avg_queue": 6.2, "queue_trend": "RISING",
            "estimated_wait_min": 11.7, "current_status": "MEDIUM",
        }
        self._save_classifier(ProbabilityClassifier())
        self._save_metadata()

    def _save_classifier(self, classifier) -> None:
        joblib.dump(Pipeline([("classifier", classifier.fit())]), self.model_path)

    def _save_metadata(self) -> None:
        self.metadata_path.write_text(json.dumps(self.metadata), encoding="utf-8")

    def _predictor(self) -> QueuePredictor:
        return QueuePredictor(self.model_path, self.metadata_path)

    def test_valid_snapshot_and_result_structure(self) -> None:
        self.assertNotIn("minute", self.snapshot)
        result = self._predictor().predict(self.snapshot)
        self.assertEqual(result, {
            "predicted_status": "HIGH", "prediction_horizon_minutes": 10,
            "probabilities": {"LOW": 0.1, "MEDIUM": 0.2, "HIGH": 0.7},
        })

    def test_current_high_and_future_low_are_valid_independent_labels(self):
        self._save_classifier(FakeClassifier(predicted_status="LOW"))
        result = self._predictor().predict({**self.snapshot, "current_status":"HIGH", "queue_count":11})
        self.assertEqual(result["predicted_status"], "LOW")
        self.assertEqual(result["prediction_horizon_minutes"], 10)

    def test_invalid_model_probabilities_are_rejected(self):
        predictor = self._predictor()
        for values in ([[float("nan"),0.1,0.2]], [[float("inf"),0,0]], [[-0.1,0.6,0.5]], [[0.1,0.1,0.1]]):
            with self.subTest(values=values), patch.object(predictor._model,"predict_proba",return_value=values):
                with self.assertRaises(ValueError): predictor.predict(self.snapshot)

    def test_invalid_queue_trend(self) -> None:
        for value in ("UP", "rising", None, []):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "queue_trend"):
                self._predictor().predict({**self.snapshot, "queue_trend": value})

    def test_invalid_current_status(self) -> None:
        for value in ("UNKNOWN", "low", None, []):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "current_status"):
                self._predictor().predict({**self.snapshot, "current_status": value})

    def test_negative_queue(self) -> None:
        for field in ("queue_count",):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                self._predictor().predict({**self.snapshot, field: -1})

    def test_negative_rates_wait_and_average_rejected(self) -> None:
        for field in ("entry_rate_per_min", "exit_rate_per_min", "rolling_avg_queue", "estimated_wait_min"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                self._predictor().predict({**self.snapshot, field: -0.1})

    def test_negative_net_growth_allowed_without_recomputing(self) -> None:
        snapshot = {**self.snapshot, "net_growth_rate_per_min": -0.7}
        predictor = self._predictor()
        predictor.predict(snapshot)
        frame = predictor._model.named_steps["classifier"].last_input_
        self.assertEqual(list(frame.columns), FEATURES)
        self.assertEqual(frame.iloc[0].to_dict(), snapshot)

    def test_nan_rejected(self) -> None:
        for field in FEATURES:
            if field not in ("queue_trend", "current_status"):
                with self.subTest(field=field), self.assertRaisesRegex((ValueError, TypeError), field):
                    validate_snapshot({**self.snapshot, field: float("nan")})

    def test_infinity_rejected(self) -> None:
        for field in FEATURES:
            if field not in ("queue_trend", "current_status"):
                for value in (float("inf"), float("-inf")):
                    with self.subTest(field=field, value=value), self.assertRaisesRegex((ValueError, TypeError), field):
                        validate_snapshot({**self.snapshot, field: value})

    def test_booleans_and_noninteger_counts_rejected(self) -> None:
        for field in ("queue_count",):
            for value in (True, False, 7.0, "7", None):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(TypeError, field):
                    validate_snapshot({**self.snapshot, field: value})

    def test_invalid_numeric_types_rejected(self) -> None:
        for field in ("entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
                      "rolling_avg_queue", "estimated_wait_min"):
            for value in (True, False, "1.4", None, 1 + 2j):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(TypeError, field):
                    validate_snapshot({**self.snapshot, field: value})

    def test_missing_features(self) -> None:
        for field in FEATURES:
            snapshot = self.snapshot.copy()
            del snapshot[field]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                self._predictor().predict(snapshot)

    def test_extra_features_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unexpected input features"):
            self._predictor().predict({**self.snapshot, "future_status": "HIGH"})

    def test_minute_is_not_accepted_as_a_live_feature(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unexpected input features.*minute"):
            self._predictor().predict({**self.snapshot, "minute": 45})

    def test_non_mapping_snapshot_rejected(self) -> None:
        with self.assertRaisesRegex(TypeError, "mapping"):
            self._predictor().predict([])

    def test_missing_model_artifact(self) -> None:
        with self.assertRaisesRegex(FileNotFoundError, "Model artifact is missing"):
            QueuePredictor(self.root / "missing.joblib", self.metadata_path)

    def test_missing_metadata(self) -> None:
        with self.assertRaisesRegex(FileNotFoundError, "Metadata file is missing"):
            QueuePredictor(self.model_path, self.root / "missing.json")

    def test_metadata_feature_mismatch(self) -> None:
        for columns in (FEATURES[:-1], list(reversed(FEATURES)), [*FEATURES, "run_id"], [*FEATURES, "minute"]):
            self.metadata["feature_columns"] = columns
            self._save_metadata()
            with self.subTest(columns=columns), self.assertRaisesRegex(ValueError, "feature_columns"):
                self._predictor()

    def test_other_metadata_schema_mismatches(self) -> None:
        for field, value in (("class_labels", ["HIGH", "LOW", "MEDIUM"]),
                             ("target_column", "current_status"),
                             ("prediction_horizon_minutes", 5),
                             ("prediction_horizon_minutes", 10.0)):
            original = self.metadata[field]
            self.metadata[field] = value
            self._save_metadata()
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                self._predictor()
            self.metadata[field] = original

    def test_malformed_metadata_json(self) -> None:
        for text in ("not json", "[]"):
            self.metadata_path.write_text(text, encoding="utf-8")
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "metadata"):
                self._predictor()

    def test_probability_mapping_uses_model_class_order(self) -> None:
        result = self._predictor().predict(self.snapshot)
        self.assertEqual(list(result["probabilities"]), ["LOW", "MEDIUM", "HIGH"])
        self.assertEqual(result["probabilities"]["HIGH"], 0.7)
        self.assertEqual(result["probabilities"]["LOW"], 0.1)
        self.assertEqual(result["probabilities"]["MEDIUM"], 0.2)

    def test_no_probability_support(self) -> None:
        self._save_classifier(FakeClassifier())
        result = self._predictor().predict(self.snapshot)
        self.assertIsNone(result["probabilities"])

    def test_unexpected_predicted_label(self) -> None:
        self._save_classifier(ProbabilityClassifier(predicted_status="UNKNOWN"))
        with self.assertRaisesRegex(ValueError, "unexpected class"):
            self._predictor().predict(self.snapshot)

    def test_artifacts_loaded_once_per_predictor(self) -> None:
        with patch("ml.predict.joblib.load", wraps=joblib.load) as load:
            predictor = self._predictor()
            for _ in range(3):
                predictor.predict(self.snapshot)
            load.assert_called_once_with(self.model_path)
        self.metadata_path.write_text("invalid after loading", encoding="utf-8")
        self.assertEqual(predictor.predict(self.snapshot)["prediction_horizon_minutes"], 10)

    def test_invalid_input_is_rejected_before_model_predict(self) -> None:
        predictor = self._predictor()
        with patch.object(predictor._model, "predict") as predict:
            with self.assertRaisesRegex(ValueError, "queue_count"):
                predictor.predict({**self.snapshot, "queue_count": -1})
            predict.assert_not_called()

    def test_corrupt_model_artifact(self) -> None:
        self.model_path.write_bytes(b"not a joblib model")
        with self.assertRaisesRegex(ValueError, "Could not load model artifact"):
            self._predictor()

    def test_non_pipeline_artifact_rejected(self) -> None:
        joblib.dump({"invalid": "model"}, self.model_path)
        with self.assertRaisesRegex(ValueError, "sklearn Pipeline"):
            self._predictor()


if __name__ == "__main__":
    unittest.main()
