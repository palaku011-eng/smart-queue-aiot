"""Tests for deterministic simulation and isolated CSV output."""

import csv
import io
import random
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from analytics.queue_engine import QueueEngine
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
                    "estimated_wait_min", "current_status",
                ])
                rows = list(reader)
            self.assertEqual(len(rows), 120)
            self.assertEqual(rows, [
                {key: str(value) for key, value in record.items()}
                for record in self.records
            ])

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

    def test_engine_provides_queue_wait_and_status(self) -> None:
        engine = QueueEngine()
        for row in self.records:
            if row["arrivals"]:
                engine.register_entry(row["arrivals"])
            if row["served"]:
                engine.register_exit(row["served"])
            with self.subTest(minute=row["minute"]):
                self.assertEqual(row["queue_count"], engine.current_queue)
                self.assertEqual(row["estimated_wait_min"], engine.estimated_wait_minutes())
                self.assertEqual(row["current_status"], engine.current_status())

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
        ])


if __name__ == "__main__":
    unittest.main()
