"""Deterministic queue counting and wait-time estimates."""

import math


class QueueEngine:
    """Track queue size and cumulative entries and actual exits."""

    def __init__(self, average_service_time_min: float = 2.0) -> None:
        """Initialize an empty queue with a positive, finite service time."""
        if isinstance(average_service_time_min, bool) or not isinstance(
            average_service_time_min, (int, float)
        ):
            raise TypeError("average_service_time_min must be a number")
        if not math.isfinite(average_service_time_min) or average_service_time_min <= 0:
            raise ValueError("average_service_time_min must be finite and greater than 0")

        self.average_service_time_min: float = float(average_service_time_min)
        self.current_queue: int = 0
        self.total_entries: int = 0
        self.total_exits: int = 0

    @staticmethod
    def _validate_count(count: int) -> None:
        """Reject non-integer and non-positive counts, including booleans."""
        if isinstance(count, bool) or not isinstance(count, int):
            raise TypeError("count must be an integer")
        if count <= 0:
            raise ValueError("count must be greater than 0")

    def register_entry(self, count: int = 1) -> None:
        """Add people to the queue and cumulative entry count."""
        self._validate_count(count)
        self.current_queue += count
        self.total_entries += count

    def register_exit(self, count: int = 1) -> int:
        """Remove up to count people and return the number actually removed."""
        self._validate_count(count)
        removed = min(count, self.current_queue)
        self.current_queue -= removed
        self.total_exits += removed
        return removed

    def estimated_wait_minutes(self) -> float:
        """Estimate waiting time from queue size and average service time."""
        return self.current_queue * self.average_service_time_min

    def current_status(self) -> str:
        """Return LOW, MEDIUM, or HIGH for the current queue size."""
        if self.current_queue <= 3:
            return "LOW"
        if self.current_queue <= 8:
            return "MEDIUM"
        return "HIGH"

    def snapshot(self) -> dict[str, int | float | str]:
        """Return the current counts, estimated wait, and queue status."""
        return {
            "current_queue": self.current_queue,
            "total_entries": self.total_entries,
            "total_exits": self.total_exits,
            "estimated_wait_min": self.estimated_wait_minutes(),
            "current_status": self.current_status(),
        }
