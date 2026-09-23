"""Unit tests for the reusable queue engine."""

import unittest

from analytics.queue_engine import QueueEngine


class TestQueueEngine(unittest.TestCase):
    """Verify counting, boundaries, validation, and snapshots."""

    def setUp(self) -> None:
        self.engine = QueueEngine()

    def test_initial_queue_is_zero(self) -> None:
        self.assertEqual(self.engine.current_queue, 0)
        self.assertEqual(self.engine.total_entries, 0)
        self.assertEqual(self.engine.total_exits, 0)
        self.assertEqual(self.engine.estimated_wait_minutes(), 0.0)
        self.assertEqual(self.engine.current_status(), "LOW")

    def test_one_entry(self) -> None:
        self.engine.register_entry()
        self.assertEqual(self.engine.current_queue, 1)

    def test_multiple_entries(self) -> None:
        self.engine.register_entry(5)
        self.engine.register_entry(2)
        self.assertEqual(self.engine.current_queue, 7)

    def test_exit_decreases_queue(self) -> None:
        self.engine.register_entry(5)
        self.assertEqual(self.engine.register_exit(2), 2)
        self.assertEqual(self.engine.current_queue, 3)
        self.assertEqual(self.engine.register_exit(), 1)
        self.assertEqual(self.engine.current_queue, 2)

    def test_exit_from_empty_queue(self) -> None:
        self.assertEqual(self.engine.register_exit(), 0)
        self.assertEqual(self.engine.current_queue, 0)
        self.assertEqual(self.engine.total_exits, 0)

    def test_exit_greater_than_queue(self) -> None:
        self.engine.register_entry(3)
        self.assertEqual(self.engine.register_exit(10), 3)
        self.assertEqual(self.engine.current_queue, 0)

    def test_total_entries(self) -> None:
        self.engine.register_entry(4)
        self.engine.register_exit(2)
        self.engine.register_entry(3)
        self.assertEqual(self.engine.total_entries, 7)

    def test_total_exits_counts_only_actual_exits(self) -> None:
        self.engine.register_entry(5)
        self.engine.register_exit(2)
        self.engine.register_exit(10)
        self.engine.register_exit(4)
        self.engine.register_entry(2)
        self.engine.register_exit()
        self.assertEqual(self.engine.total_exits, 6)
        self.assertEqual(self.engine.current_queue, 1)

    def test_wait_time_calculation(self) -> None:
        self.engine.register_entry(3)
        self.assertEqual(self.engine.estimated_wait_minutes(), 6.0)
        engine = QueueEngine(average_service_time_min=1.5)
        engine.register_entry(3)
        self.assertEqual(engine.estimated_wait_minutes(), 4.5)
        engine.register_exit()
        self.assertEqual(engine.estimated_wait_minutes(), 3.0)

    def test_low_boundary_at_three(self) -> None:
        self.engine.register_entry(3)
        self.assertEqual(self.engine.current_status(), "LOW")

    def test_medium_boundaries(self) -> None:
        for count in (4, 8):
            with self.subTest(count=count):
                engine = QueueEngine()
                engine.register_entry(count)
                self.assertEqual(engine.current_status(), "MEDIUM")

    def test_high_boundary_at_nine(self) -> None:
        self.engine.register_entry(9)
        self.assertEqual(self.engine.current_status(), "HIGH")

    def test_invalid_entry_counts(self) -> None:
        self.engine.register_entry(2)
        before = self.engine.snapshot()
        for count in (0, -1, -10):
            with self.subTest(count=count):
                with self.assertRaises(ValueError):
                    self.engine.register_entry(count)
                self.assertEqual(self.engine.snapshot(), before)
        for count in (True, False, 1.0, 1.5, "2", None, [], {}):
            with self.subTest(count=count):
                with self.assertRaises(TypeError):
                    self.engine.register_entry(count)
                self.assertEqual(self.engine.snapshot(), before)

    def test_invalid_exit_counts(self) -> None:
        self.engine.register_entry(2)
        before = self.engine.snapshot()
        for count in (0, -1, -10):
            with self.subTest(count=count):
                with self.assertRaises(ValueError):
                    self.engine.register_exit(count)
                self.assertEqual(self.engine.snapshot(), before)
        for count in (True, False, 1.0, 1.5, "2", None, [], {}):
            with self.subTest(count=count):
                with self.assertRaises(TypeError):
                    self.engine.register_exit(count)
                self.assertEqual(self.engine.snapshot(), before)

    def test_invalid_average_service_time(self) -> None:
        for value in (0, -1, -0.5, float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    QueueEngine(value)
        for value in (True, False, "2", None, [], {}):
            with self.subTest(value=value):
                with self.assertRaises(TypeError):
                    QueueEngine(value)

    def test_positive_integer_average_service_time(self) -> None:
        engine = QueueEngine(3)
        engine.register_entry(2)
        self.assertEqual(engine.estimated_wait_minutes(), 6.0)

    def test_snapshot_contents(self) -> None:
        self.engine.register_entry(6)
        self.engine.register_exit(2)
        snapshot = self.engine.snapshot()
        self.assertEqual(snapshot, {
            "current_queue": 4,
            "total_entries": 6,
            "total_exits": 2,
            "estimated_wait_min": 8.0,
            "current_status": "MEDIUM",
        })
        snapshot["current_queue"] = 100
        self.assertEqual(self.engine.current_queue, 4)


if __name__ == "__main__":
    unittest.main()
