"""Recent-window analytics for consecutive one-minute queue observations."""

import math
from collections import deque
from collections.abc import Iterable, Mapping


class QueueMetrics:
    """Analyze a copied window of chronological, consecutive minute records.

    window_size selects the latest N records. Short windows use the number
    actually available as the rate denominator. Empty input produces zero
    metrics and STABLE trend; a single record also has STABLE trend.
    Missing minutes are rejected rather than assumed to contain no activity.
    Extra record fields are ignored.
    """

    def __init__(
        self,
        records: Iterable[Mapping[str, object]],
        window_size: int = 5,
        fallback_service_time_min: float = 2.0,
        trend_tolerance: float = 0.1,
    ) -> None:
        """Validate records and settings; tolerance is in people per minute."""
        if isinstance(window_size, bool) or not isinstance(window_size, int):
            raise TypeError("window_size must be an integer")
        if window_size <= 0:
            raise ValueError("window_size must be greater than 0")
        for name, value in (
            ("fallback_service_time_min", fallback_service_time_min),
            ("trend_tolerance", trend_tolerance),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f"{name} must be a number")
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and non-negative")
        if fallback_service_time_min == 0:
            raise ValueError("fallback_service_time_min must be greater than 0")

        self._fallback_service_time_min = float(fallback_service_time_min)
        self._trend_tolerance = float(trend_tolerance)
        self._records: deque[dict[str, int]] = deque(maxlen=window_size)
        previous_minute: int | None = None
        for index, record in enumerate(records):
            if not isinstance(record, Mapping):
                raise TypeError(f"record {index} must be a mapping")
            copied: dict[str, int] = {}
            for field in ("minute", "arrivals", "served", "queue_count"):
                if field not in record:
                    raise ValueError(f"record {index} is missing {field}")
                value = record[field]
                if isinstance(value, bool) or not isinstance(value, int):
                    raise TypeError(f"record {index}: {field} must be an integer")
                if value < 0:
                    raise ValueError(f"record {index}: {field} must be non-negative")
                copied[field] = value
            if previous_minute is not None and copied["minute"] != previous_minute + 1:
                raise ValueError(f"record {index}: minute must follow the previous minute")
            previous_minute = copied["minute"]
            self._records.append(copied)

    def _mean(self, field: str) -> float:
        """Average a field over the available observations."""
        if not self._records:
            return 0.0
        return sum(record[field] for record in self._records) / len(self._records)

    def entry_rate_per_min(self) -> float:
        """Return mean arrivals per minute in the recent window."""
        return self._mean("arrivals")

    def exit_rate_per_min(self) -> float:
        """Return mean actual departures per minute in the recent window."""
        return self._mean("served")

    def net_growth_rate_per_min(self) -> float:
        """Return the entry rate minus the exit rate."""
        return self.entry_rate_per_min() - self.exit_rate_per_min()

    def rolling_avg_queue(self) -> float:
        """Return the mean observed queue length in the recent window."""
        return self._mean("queue_count")

    def queue_trend(self) -> str:
        """Classify first-to-last queue change per minute using the tolerance."""
        if len(self._records) < 2:
            return "STABLE"
        first, last = self._records[0], self._records[-1]
        change_per_min = (last["queue_count"] - first["queue_count"]) / (
            last["minute"] - first["minute"]
        )
        if change_per_min > self._trend_tolerance:
            return "RISING"
        if change_per_min < -self._trend_tolerance:
            return "FALLING"
        return "STABLE"

    def estimated_wait_minutes(self) -> float:
        """Estimate wait using recent departures, falling back when none occur."""
        current_queue = self._records[-1]["queue_count"] if self._records else 0
        service_rate = self.exit_rate_per_min()
        if service_rate > 0:
            return current_queue / service_rate
        return current_queue * self._fallback_service_time_min

    def summary(self) -> dict[str, float | str]:
        """Return all recent-window metrics without changing input records."""
        return {
            "entry_rate_per_min": self.entry_rate_per_min(),
            "exit_rate_per_min": self.exit_rate_per_min(),
            "net_growth_rate_per_min": self.net_growth_rate_per_min(),
            "rolling_avg_queue": self.rolling_avg_queue(),
            "queue_trend": self.queue_trend(),
            "estimated_wait_min": self.estimated_wait_minutes(),
        }
