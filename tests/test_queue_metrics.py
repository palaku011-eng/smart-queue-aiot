"""Deterministic tests for recent-window queue analytics."""

import unittest

from analytics.queue_metrics import QueueMetrics


class TestQueueMetrics(unittest.TestCase):
    """Verify metric calculations, window semantics, and validation."""

    def setUp(self) -> None:
        self.records = [
            {"minute": 10, "arrivals": 4, "served": 1, "queue_count": 3},
            {"minute": 11, "arrivals": 2, "served": 1, "queue_count": 4},
            {"minute": 12, "arrivals": 3, "served": 1, "queue_count": 6},
        ]
        self.metrics = QueueMetrics(self.records)

    def test_entry_rate(self) -> None:
        self.assertEqual(self.metrics.entry_rate_per_min(), 3.0)

    def test_exit_rate(self) -> None:
        self.assertEqual(self.metrics.exit_rate_per_min(), 1.0)

    def test_net_growth_rate(self) -> None:
        self.assertEqual(self.metrics.net_growth_rate_per_min(), 2.0)

    def test_rolling_average(self) -> None:
        self.assertAlmostEqual(self.metrics.rolling_avg_queue(), 13 / 3)

    def test_rising_trend(self) -> None:
        self.assertEqual(self.metrics.queue_trend(), "RISING")

    def test_falling_trend(self) -> None:
        records = [
            {"minute": 0, "arrivals": 0, "served": 2, "queue_count": 6},
            {"minute": 1, "arrivals": 0, "served": 2, "queue_count": 4},
            {"minute": 2, "arrivals": 0, "served": 2, "queue_count": 2},
        ]
        metrics = QueueMetrics(records)
        self.assertEqual(metrics.queue_trend(), "FALLING")
        self.assertEqual(metrics.net_growth_rate_per_min(), -2.0)

    def test_stable_trend(self) -> None:
        for queues in ((5, 5, 5), (5, 6, 5)):
            with self.subTest(queues=queues):
                records = [
                    {"minute": minute, "arrivals": 1, "served": 1, "queue_count": queue}
                    for minute, queue in enumerate(queues)
                ]
                self.assertEqual(QueueMetrics(records).queue_trend(), "STABLE")

    def test_tolerance_includes_small_positive_and_negative_changes(self) -> None:
        for change in (-1, 1):
            with self.subTest(change=change):
                records = [
                    {"minute": minute, "arrivals": 1, "served": 1, "queue_count": 5}
                    for minute in range(11)
                ]
                records[-1]["queue_count"] += change
                self.assertEqual(QueueMetrics(records, window_size=11).queue_trend(), "STABLE")
                self.assertEqual(
                    QueueMetrics(records, window_size=11, trend_tolerance=0).queue_trend(),
                    "RISING" if change > 0 else "FALLING",
                )

    def test_service_rate_wait(self) -> None:
        records = [
            {"minute": 0, "arrivals": 4, "served": 0, "queue_count": 4},
            {"minute": 1, "arrivals": 0, "served": 1, "queue_count": 3},
        ]
        metrics = QueueMetrics(records, fallback_service_time_min=10)
        self.assertEqual(metrics.exit_rate_per_min(), 0.5)
        self.assertEqual(metrics.estimated_wait_minutes(), 6.0)

    def test_fallback_wait(self) -> None:
        records = [{"minute": 0, "arrivals": 3, "served": 0, "queue_count": 3}]
        self.assertEqual(QueueMetrics(records).estimated_wait_minutes(), 6.0)
        self.assertEqual(
            QueueMetrics(records, fallback_service_time_min=1.5).estimated_wait_minutes(), 4.5
        )

    def test_empty_input(self) -> None:
        self.assertEqual(QueueMetrics([]).summary(), {
            "entry_rate_per_min": 0.0,
            "exit_rate_per_min": 0.0,
            "net_growth_rate_per_min": 0.0,
            "rolling_avg_queue": 0.0,
            "queue_trend": "STABLE",
            "estimated_wait_min": 0.0,
        })

    def test_one_record_window(self) -> None:
        self.assertEqual(QueueMetrics(self.records, window_size=1).summary(), {
            "entry_rate_per_min": 3.0,
            "exit_rate_per_min": 1.0,
            "net_growth_rate_per_min": 2.0,
            "rolling_avg_queue": 6.0,
            "queue_trend": "STABLE",
            "estimated_wait_min": 6.0,
        })

    def test_zero_queue_has_zero_wait(self) -> None:
        for served in (0, 2):
            with self.subTest(served=served):
                records = [{"minute": 0, "arrivals": 2, "served": served, "queue_count": 0}]
                self.assertEqual(QueueMetrics(records).estimated_wait_minutes(), 0.0)

    def test_invalid_window_size(self) -> None:
        for value in (0, -1):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "window_size"):
                QueueMetrics(self.records, window_size=value)
        for value in (True, False, 2.0, "2", None):
            with self.subTest(value=value), self.assertRaisesRegex(TypeError, "window_size"):
                QueueMetrics(self.records, window_size=value)

    def test_malformed_records(self) -> None:
        for record in (None, [], "record", 5):
            with self.subTest(record=record), self.assertRaisesRegex(TypeError, "record 0"):
                QueueMetrics([record])
        for field in self.records[0]:
            record = self.records[0].copy()
            del record[field]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                QueueMetrics([record])
            for value in (True, False, 1.0, "1", None):
                record = {**self.records[0], field: value}
                with self.subTest(field=field, value=value), self.assertRaisesRegex(TypeError, field):
                    QueueMetrics([record])
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                QueueMetrics([{**self.records[0], field: -1}])

    def test_invalid_minute_order_or_gaps(self) -> None:
        for minute in (9, 10, 12):
            records = [self.records[0], {**self.records[1], "minute": minute}]
            with self.subTest(minute=minute), self.assertRaisesRegex(ValueError, "minute"):
                QueueMetrics(records)

    def test_window_uses_only_recent_records(self) -> None:
        records = [
            {"minute": 0, "arrivals": 100, "served": 0, "queue_count": 100},
            {"minute": 1, "arrivals": 0, "served": 96, "queue_count": 4},
            {"minute": 2, "arrivals": 0, "served": 0, "queue_count": 4},
            {"minute": 3, "arrivals": 1, "served": 0, "queue_count": 5},
        ]
        self.assertEqual(QueueMetrics(records, window_size=2).summary(), {
            "entry_rate_per_min": 0.5,
            "exit_rate_per_min": 0.0,
            "net_growth_rate_per_min": 0.5,
            "rolling_avg_queue": 4.5,
            "queue_trend": "RISING",
            "estimated_wait_min": 10.0,
        })

    def test_summary(self) -> None:
        self.assertEqual(self.metrics.summary(), {
            "entry_rate_per_min": 3.0,
            "exit_rate_per_min": 1.0,
            "net_growth_rate_per_min": 2.0,
            "rolling_avg_queue": 13 / 3,
            "queue_trend": "RISING",
            "estimated_wait_min": 6.0,
        })

    def test_invalid_numeric_settings(self) -> None:
        for name in ("fallback_service_time_min", "trend_tolerance"):
            for value in (-1, float("nan"), float("inf"), float("-inf")):
                with self.subTest(name=name, value=value), self.assertRaisesRegex(ValueError, name):
                    QueueMetrics([], **{name: value})
            for value in (True, False, "2", None):
                with self.subTest(name=name, value=value), self.assertRaisesRegex(TypeError, name):
                    QueueMetrics([], **{name: value})
        with self.assertRaisesRegex(ValueError, "fallback_service_time_min"):
            QueueMetrics([], fallback_service_time_min=0)

    def test_input_is_copied_and_extra_fields_are_allowed(self) -> None:
        records = [{**row, "current_status": "LOW"} for row in self.records]
        metrics = QueueMetrics(iter(records))
        before = metrics.summary()
        self.assertEqual(records[0]["current_status"], "LOW")
        records[-1]["queue_count"] = 100
        self.assertEqual(metrics.summary(), before)


if __name__ == "__main__":
    unittest.main()
