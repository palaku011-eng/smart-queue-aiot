"""Tests for future-label alignment, run isolation, and dataset output."""

import csv
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import call, patch

from data.generate_ml_dataset import (
    DEFAULT_OUTPUT_PATH,
    generate_dataset,
    summarize_dataset,
    write_dataset,
)
from simulation.queue_simulator import simulate_queue


EXPECTED_COLUMNS = [
    "run_id", "minute", "queue_count", "entry_rate_per_min", "exit_rate_per_min",
    "net_growth_rate_per_min", "rolling_avg_queue", "queue_trend",
    "estimated_wait_min", "current_status", "future_status",
]


class TestMLDatasetGenerator(unittest.TestCase):
    """Verify reusable generation without writing to the project data directory."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.records = generate_dataset(num_runs=5)

    def test_sample_count(self) -> None:
        records = generate_dataset(num_runs=3, duration_minutes=15, prediction_horizon=4)
        self.assertEqual(len(records), 33)
        self.assertEqual(len(self.records), 550)

    def test_future_status_is_exactly_horizon_minutes_later(self) -> None:
        for horizon in (3, 10):
            samples = generate_dataset(num_runs=2, prediction_horizon=horizon)
            sources = {run: simulate_queue(seed=1000 + run) for run in range(2)}
            for sample in samples:
                with self.subTest(horizon=horizon, run=sample["run_id"], minute=sample["minute"]):
                    future = sources[sample["run_id"]][sample["minute"] + horizon]
                    self.assertEqual(future["minute"], sample["minute"] + horizon)
                    self.assertEqual(sample["future_status"], future["current_status"])

    def test_features_are_copied_from_current_minute_only(self) -> None:
        sources = {run: simulate_queue(seed=1000 + run) for run in range(5)}
        for sample in self.records:
            current = sources[sample["run_id"]][sample["minute"]]
            for field in EXPECTED_COLUMNS[1:-1]:
                with self.subTest(run=sample["run_id"], minute=sample["minute"], field=field):
                    self.assertEqual(sample[field], current[field])

    def test_no_samples_cross_run_boundaries(self) -> None:
        self.assertEqual(Counter(row["run_id"] for row in self.records), dict.fromkeys(range(5), 110))
        for run_id in range(5):
            samples = [row for row in self.records if row["run_id"] == run_id]
            self.assertEqual([row["minute"] for row in samples], list(range(110)))
        # When only one target fits, it must still belong to its own source run.
        sources = [simulate_queue(duration_minutes=4, seed=seed) for seed in (1, 2)]
        sources[0][-1]["current_status"] = "HIGH"
        sources[1][-1]["current_status"] = "MEDIUM"
        with patch("data.generate_ml_dataset.simulate_queue", side_effect=sources):
            samples = generate_dataset(num_runs=2, duration_minutes=4, prediction_horizon=3)
        self.assertEqual([(row["run_id"], row["minute"], row["future_status"]) for row in samples],
                         [(0, 0, "HIGH"), (1, 0, "MEDIUM")])

    def test_same_settings_are_reproducible(self) -> None:
        self.assertEqual(self.records, generate_dataset(num_runs=5))

    def test_each_run_uses_a_unique_deterministic_seed(self) -> None:
        with patch("data.generate_ml_dataset.simulate_queue", wraps=simulate_queue) as simulate:
            generate_dataset(num_runs=3, duration_minutes=12, prediction_horizon=2)
        self.assertEqual(simulate.call_args_list, [
            call(duration_minutes=12, seed=1000),
            call(duration_minutes=12, seed=1001),
            call(duration_minutes=12, seed=1002),
        ])

    def test_different_seeds_produce_variation(self) -> None:
        first = generate_dataset(num_runs=1, start_seed=1000)
        second = generate_dataset(num_runs=1, start_seed=1001)
        self.assertNotEqual(first, second)
        self.assertNotEqual(
            [row["queue_count"] for row in first], [row["queue_count"] for row in second]
        )

    def test_required_columns_only(self) -> None:
        for sample in self.records:
            self.assertEqual(set(sample), set(EXPECTED_COLUMNS))

    def test_future_status_labels(self) -> None:
        self.assertTrue(all(row["future_status"] in {"LOW", "MEDIUM", "HIGH"} for row in self.records))

    def test_all_target_classes_appear(self) -> None:
        records = generate_dataset(num_runs=20)
        self.assertEqual({row["future_status"] for row in records}, {"LOW", "MEDIUM", "HIGH"})

    def test_queue_counts_non_negative(self) -> None:
        self.assertTrue(all(row["queue_count"] >= 0 for row in self.records))

    def test_csv_header_row_count_and_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "nested" / "dataset.csv"
            write_dataset(self.records, path)
            with path.open(newline="", encoding="utf-8") as stream:
                reader = csv.DictReader(stream)
                self.assertEqual(reader.fieldnames, EXPECTED_COLUMNS)
                saved = list(reader)
        self.assertEqual(len(saved), len(self.records))
        for output, source in zip(saved, self.records):
            for field, value in source.items():
                if isinstance(value, float):
                    self.assertRegex(output[field], r"^-?\d+\.\d{3}$")
                    self.assertAlmostEqual(float(output[field]), value, delta=0.0005)
                else:
                    self.assertEqual(output[field], str(value))

    def test_rounding_only_occurs_during_csv_output(self) -> None:
        source = simulate_queue(duration_minutes=4)
        source[0]["entry_rate_per_min"] = 1 / 3
        source[0]["estimated_wait_min"] = 10 / 3
        with patch("data.generate_ml_dataset.simulate_queue", return_value=source):
            records = generate_dataset(num_runs=1, duration_minutes=4, prediction_horizon=1)
        self.assertEqual(records[0]["entry_rate_per_min"], 1 / 3)
        self.assertEqual(records[0]["estimated_wait_min"], 10 / 3)
        before = [row.copy() for row in records]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "dataset.csv"
            write_dataset(records, path)
            with path.open(newline="", encoding="utf-8") as stream:
                saved = list(csv.DictReader(stream))
        self.assertEqual(saved[0]["entry_rate_per_min"], "0.333")
        self.assertEqual(saved[0]["estimated_wait_min"], "3.333")
        self.assertEqual(records, before)

    def test_invalid_run_count(self) -> None:
        self._assert_invalid_positive_integer("num_runs")

    def test_invalid_prediction_horizon(self) -> None:
        self._assert_invalid_positive_integer("prediction_horizon")

    def test_invalid_duration(self) -> None:
        self._assert_invalid_positive_integer("duration_minutes")

    def _assert_invalid_positive_integer(self, field: str) -> None:
        for value in (0, -1):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, field):
                generate_dataset(**{field: value})
        for value in (True, False, 1.0, "1", None):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(TypeError, field):
                generate_dataset(**{field: value})

    def test_horizon_must_be_less_than_duration(self) -> None:
        for horizon in (12, 13):
            with self.subTest(horizon=horizon), self.assertRaisesRegex(ValueError, "prediction_horizon"):
                generate_dataset(num_runs=1, duration_minutes=12, prediction_horizon=horizon)

    def test_invalid_start_seed(self) -> None:
        for value in (True, False, 1.0, "1000", None):
            with self.subTest(value=value), self.assertRaisesRegex(TypeError, "start_seed"):
                generate_dataset(num_runs=1, start_seed=value)

    def test_summary(self) -> None:
        records = [
            {"run_id": 0, "future_status": "LOW"},
            {"run_id": 0, "future_status": "MEDIUM"},
            {"run_id": 1, "future_status": "HIGH"},
            {"run_id": 1, "future_status": "HIGH"},
        ]
        self.assertEqual(summarize_dataset(records), {
            "simulation_runs": 2,
            "samples_generated": 4,
            "target_counts": {"LOW": 1, "MEDIUM": 1, "HIGH": 2},
            "target_percentages": {"LOW": 25.0, "MEDIUM": 25.0, "HIGH": 50.0},
        })

    def test_empty_summary(self) -> None:
        summary = summarize_dataset([])
        self.assertEqual(summary["simulation_runs"], 0)
        self.assertEqual(summary["samples_generated"], 0)
        self.assertEqual(summary["target_counts"], {"LOW": 0, "MEDIUM": 0, "HIGH": 0})
        self.assertEqual(summary["target_percentages"], {"LOW": 0.0, "MEDIUM": 0.0, "HIGH": 0.0})

    def test_output_path_is_anchored_to_project(self) -> None:
        self.assertTrue(DEFAULT_OUTPUT_PATH.is_absolute())
        self.assertEqual(
            DEFAULT_OUTPUT_PATH,
            Path(__file__).resolve().parents[1] / "data" / "synthetic" / "ml_queue_dataset.csv",
        )


if __name__ == "__main__":
    unittest.main()
