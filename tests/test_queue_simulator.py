"""Tests for deterministic simulation and isolated CSV output."""

import csv
import io
import random
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from analytics.queue_engine import QueueEngine
from analytics.queue_metrics import QueueMetrics
from simulation.queue_simulator import (
    DEFAULT_OUTPUT_PATH,
    get_traffic_parameters,
    print_summary,
    simulate_queue,
    write_csv,
)


class TestQueueSimulator(unittest.TestCase):
    """Check simulation invariants, traffic phases, and output."""

    def setUp(self) -> None:
        self.records = simulate_queue()

    def test_default_duration(self) -> None:
        self.assertEqual(len(self.records), 120)
        self.assertEqual([row["minute"] for row in self.records], list(range(120)))

    def test_same_seed_is_reproducible(self) -> None:
        self.assertEqual(self.records, simulate_queue(seed=42))
        self.assertEqual(simulate_queue(seed=7), simulate_queue(seed=7))
        self.assertNotEqual(self.records, simulate_queue(seed=7))

    def test_global_random_state_unchanged(self) -> None:
        before = random.getstate()
        simulate_queue(seed=7)
        self.assertEqual(random.getstate(), before)

    def test_queue_never_negative(self) -> None:
        for seed in (0, 7, 42, 123):
            with self.subTest(seed=seed):
                self.assertTrue(all(row["queue_count"] >= 0 for row in simulate_queue(seed=seed)))

    def test_queue_conservation(self) -> None:
        previous_queue = 0
        for row in self.records:
            with self.subTest(minute=row["minute"]):
                self.assertEqual(
                    row["queue_count"], previous_queue + row["arrivals"] - row["served"]
                )
            previous_queue = row["queue_count"]

    def test_served_never_exceeds_available_people(self) -> None:
        previous_queue = 0
        for row in self.records:
            with self.subTest(minute=row["minute"]):
                self.assertGreaterEqual(row["served"], 0)
                self.assertLessEqual(row["served"], previous_queue + row["arrivals"])
            previous_queue = row["queue_count"]

    def test_csv_header_and_rows(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "nested" / "queue.csv"
            write_csv(self.records, path)
            with path.open(newline="", encoding="utf-8") as csv_file:
                reader = csv.DictReader(csv_file)
                self.assertEqual(reader.fieldnames, [
                    "minute", "arrivals", "served", "queue_count",
                    "entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
                    "rolling_avg_queue", "queue_trend", "estimated_wait_min", "current_status",
                ])
                rows = list(reader)
            self.assertEqual(len(rows), 120)
            for saved, record in zip(rows, self.records):
                for key, value in record.items():
                    with self.subTest(minute=record["minute"], field=key):
                        if isinstance(value, float):
                            self.assertRegex(saved[key], r"^-?\d+\.\d{3}$")
                            self.assertAlmostEqual(float(saved[key]), value, delta=0.0005)
                        else:
                            self.assertEqual(saved[key], str(value))

    def test_statuses_are_valid(self) -> None:
        self.assertTrue(all(
            row["current_status"] in {"LOW", "MEDIUM", "HIGH"} for row in self.records
        ))

    def test_meaningful_queue_activity(self) -> None:
        self.assertGreater(sum(row["arrivals"] for row in self.records), 0)
        self.assertGreater(sum(row["served"] for row in self.records), 0)
        self.assertGreater(max(row["queue_count"] for row in self.records), 0)
        self.assertGreater(self.records[74]["queue_count"], self.records[29]["queue_count"])
        self.assertLess(self.records[-1]["queue_count"], self.records[74]["queue_count"])

    def test_engine_provides_queue_and_status(self) -> None:
        engine = QueueEngine()
        for row in self.records:
            if row["arrivals"]:
                engine.register_entry(row["arrivals"])
            if row["served"]:
                engine.register_exit(row["served"])
            with self.subTest(minute=row["minute"]):
                self.assertEqual(row["queue_count"], engine.current_queue)
                self.assertEqual(row["current_status"], engine.current_status())

    def test_all_analytics_fields_are_present(self) -> None:
        expected = {
            "minute", "arrivals", "served", "queue_count", "entry_rate_per_min",
            "exit_rate_per_min", "net_growth_rate_per_min", "rolling_avg_queue",
            "queue_trend", "estimated_wait_min", "current_status",
        }
        for row in self.records:
            self.assertEqual(set(row), expected)

    def test_analytics_are_non_negative_where_appropriate(self) -> None:
        for row in self.records:
            for field in (
                "entry_rate_per_min", "exit_rate_per_min", "rolling_avg_queue",
                "estimated_wait_min",
            ):
                with self.subTest(minute=row["minute"], field=field):
                    self.assertGreaterEqual(row[field], 0)
        self.assertTrue(any(row["net_growth_rate_per_min"] < 0 for row in self.records))

    def test_trends_are_valid(self) -> None:
        self.assertTrue(all(
            row["queue_trend"] in {"RISING", "STABLE", "FALLING"} for row in self.records
        ))

    def test_analytics_match_queue_metrics(self) -> None:
        for index, row in enumerate(self.records):
            recent = self.records[max(0, index - 4):index + 1]
            expected = QueueMetrics(recent, window_size=5).summary()
            for field, value in expected.items():
                with self.subTest(minute=index, field=field):
                    self.assertEqual(row[field], value)

    def test_partial_windows_and_unrounded_calculations(self) -> None:
        traffic = [((3,), (0,)), ((0,), (1,)), ((0,), (0,)), ((1,), (0,))]
        with patch("simulation.queue_simulator.get_traffic_parameters", side_effect=traffic):
            records = simulate_queue(duration_minutes=4)
        for index, row in enumerate(records):
            expected = QueueMetrics(records[:index + 1]).summary()
            for field, value in expected.items():
                with self.subTest(minute=index, field=field):
                    self.assertEqual(row[field], value)
        self.assertEqual(records[0]["queue_trend"], "STABLE")
        self.assertEqual(records[0]["estimated_wait_min"], 6.0)
        self.assertEqual(records[2]["exit_rate_per_min"], 1 / 3)
        self.assertEqual(records[2]["estimated_wait_min"], 6.0)

    def test_only_latest_five_records_contribute_to_metrics(self) -> None:
        traffic = [((10,), (1,))] + [((0,), (0,))] * 5
        with patch("simulation.queue_simulator.get_traffic_parameters", side_effect=traffic):
            records = simulate_queue(duration_minutes=6)
        self.assertGreater(records[4]["entry_rate_per_min"], 0)
        self.assertGreater(records[4]["exit_rate_per_min"], 0)
        self.assertEqual(records[-1]["entry_rate_per_min"], 0)
        self.assertEqual(records[-1]["exit_rate_per_min"], 0)
        self.assertEqual(records[-1]["queue_trend"], "STABLE")
        expected = QueueMetrics(records[-5:]).summary()
        for field, value in expected.items():
            self.assertEqual(records[-1][field], value)

    def test_csv_rounding_preserves_in_memory_precision(self) -> None:
        traffic = [((3,), (0,)), ((0,), (1,)), ((0,), (0,))]
        with patch("simulation.queue_simulator.get_traffic_parameters", side_effect=traffic):
            records = simulate_queue(duration_minutes=3)
        before = [row.copy() for row in records]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.csv"
            write_csv(records, path)
            with path.open(newline="", encoding="utf-8") as csv_file:
                saved = list(csv.DictReader(csv_file))
        self.assertEqual(saved[-1]["exit_rate_per_min"], "0.333")
        self.assertEqual(saved[-1]["rolling_avg_queue"], "2.333")
        self.assertEqual(saved[-1]["estimated_wait_min"], "6.000")
        self.assertEqual(records, before)

    def test_low_phase_stays_relatively_uncongested(self) -> None:
        low = self.records[:30]
        low_intervals = sum(row["current_status"] == "LOW" for row in low)
        self.assertGreaterEqual(low_intervals / len(low), 0.8)
        self.assertFalse(any(row["current_status"] == "HIGH" for row in low))

    def test_peak_phase_builds_congestion(self) -> None:
        peak = self.records[30:75]
        self.assertGreater(
            sum(row["arrivals"] for row in peak), sum(row["served"] for row in peak)
        )
        self.assertGreater(peak[-1]["queue_count"], self.records[29]["queue_count"])
        self.assertTrue(any(row["current_status"] == "HIGH" for row in peak))

    def test_recovery_reduces_backlog_through_medium(self) -> None:
        peak = self.records[30:75]
        recovery = self.records[75:]
        self.assertGreater(
            sum(row["served"] for row in recovery), sum(row["arrivals"] for row in recovery)
        )
        self.assertLess(recovery[-1]["queue_count"], peak[-1]["queue_count"])
        self.assertLess(
            recovery[-1]["queue_count"], max(row["queue_count"] for row in peak)
        )
        statuses = [row["current_status"] for row in recovery]
        self.assertIn("HIGH", statuses)
        self.assertIn("MEDIUM", statuses[statuses.index("HIGH") + 1:])
        self.assertIn(statuses[-1], {"LOW", "MEDIUM"})

    def test_traffic_phase_boundaries(self) -> None:
        for minute in (0, 29, 30, 74, 75, 119, 120):
            with self.subTest(minute=minute):
                arrivals, service = get_traffic_parameters(minute)
                mean_arrivals = sum(arrivals) / len(arrivals)
                mean_service = sum(service) / len(service)
                if 30 <= minute < 75:
                    self.assertGreater(mean_arrivals, mean_service)
                else:
                    self.assertLess(mean_arrivals, mean_service)

    def test_custom_and_empty_durations(self) -> None:
        self.assertEqual(len(simulate_queue(duration_minutes=5)), 5)
        self.assertEqual(simulate_queue(duration_minutes=0), [])
        output = io.StringIO()
        with redirect_stdout(output):
            print_summary([])
        self.assertIn("Final queue: 0", output.getvalue())
        self.assertIn("Average queue: 0.00", output.getvalue())
        self.assertIn("Final entry rate: 0.000 people/min", output.getvalue())
        self.assertIn("Final exit/service rate: 0.000 people/min", output.getvalue())
        self.assertIn("Final queue trend: STABLE", output.getvalue())
        self.assertIn("Final estimated wait: 0.000 min", output.getvalue())

    def test_invalid_duration(self) -> None:
        with self.assertRaises(ValueError):
            simulate_queue(duration_minutes=-1)
        for value in (True, False, 1.5, "120", None):
            with self.subTest(value=value):
                with self.assertRaises(TypeError):
                    simulate_queue(duration_minutes=value)

    def test_default_path_is_project_relative(self) -> None:
        self.assertTrue(DEFAULT_OUTPUT_PATH.is_absolute())
        self.assertEqual(
            DEFAULT_OUTPUT_PATH,
            Path(__file__).resolve().parents[1] / "data" / "synthetic" / "queue_simulation.csv",
        )

    def test_summary_uses_actual_served_and_recorded_statuses(self) -> None:
        records = simulate_queue(duration_minutes=1)
        output = io.StringIO()
        with redirect_stdout(output):
            print_summary(records)
        self.assertEqual(output.getvalue().splitlines(), [
            f"Total arrivals: {records[0]['arrivals']}",
            f"Total actually served: {records[0]['served']}",
            f"Final queue: {records[0]['queue_count']}",
            f"Maximum queue: {records[0]['queue_count']}",
            f"Average queue: {records[0]['queue_count']:.2f}",
            "LOW intervals: 1", "MEDIUM intervals: 0", "HIGH intervals: 0",
            f"Final entry rate: {records[0]['entry_rate_per_min']:.3f} people/min",
            f"Final exit/service rate: {records[0]['exit_rate_per_min']:.3f} people/min",
            f"Final queue trend: {records[0]['queue_trend']}",
            f"Final estimated wait: {records[0]['estimated_wait_min']:.3f} min",
        ])


if __name__ == "__main__":
    unittest.main()
