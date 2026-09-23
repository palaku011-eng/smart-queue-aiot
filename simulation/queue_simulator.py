"""Generate deterministic minute-by-minute synthetic queue activity."""

import csv
import random
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TypedDict

from analytics.queue_engine import QueueEngine


DEFAULT_OUTPUT_PATH = (
    Path(__file__).resolve().parents[1] / "data" / "synthetic" / "queue_simulation.csv"
)
CSV_COLUMNS = (
    "minute", "arrivals", "served", "queue_count", "estimated_wait_min", "current_status"
)


class QueueRecord(TypedDict):
    """Queue observations at the end of one simulated minute."""

    minute: int
    arrivals: int
    served: int
    queue_count: int
    estimated_wait_min: float
    current_status: str


def get_traffic_parameters(minute: int) -> tuple[tuple[int, ...], tuple[int, ...]]:
    """Return arrival and service samples; repeated values provide weights.

    Mean arrivals per minute are 0.2 before minute 30, 0.75 through
    minute 74, and 1/3 thereafter. Recovery continues for longer runs.
    Mean service capacity rises from 0.5 to 0.75 people per minute during
    recovery, modeling improved throughput while the backlog clears.
    """
    if minute < 30:
        arrivals = (0, 0, 0, 0, 1)
        service = (0, 1)
    elif minute < 75:
        arrivals = (0, 1, 1, 1)
        service = (0, 1)
    else:
        arrivals = (0, 0, 1)
        service = (0, 1, 1, 1)
    return arrivals, service


def simulate_queue(duration_minutes: int = 120, seed: int = 42) -> list[QueueRecord]:
    """Return end-of-minute observations using a fresh engine and local RNG."""
    if isinstance(duration_minutes, bool) or not isinstance(duration_minutes, int):
        raise TypeError("duration_minutes must be an integer")
    if duration_minutes < 0:
        raise ValueError("duration_minutes must be non-negative")

    rng = random.Random(seed)
    engine = QueueEngine()
    records: list[QueueRecord] = []
    for minute in range(duration_minutes):
        arrival_samples, service_samples = get_traffic_parameters(minute)
        arrivals = rng.choice(arrival_samples)
        requested_service = rng.choice(service_samples)
        if arrivals > 0:
            engine.register_entry(arrivals)
        served = engine.register_exit(requested_service) if requested_service > 0 else 0
        records.append({
            "minute": minute,
            "arrivals": arrivals,
            "served": served,
            "queue_count": engine.current_queue,
            "estimated_wait_min": engine.estimated_wait_minutes(),
            "current_status": engine.current_status(),
        })
    return records


def write_csv(
    records: Iterable[QueueRecord], output_path: str | Path = DEFAULT_OUTPUT_PATH
) -> None:
    """Write records with the stable CSV schema, creating parent directories."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(records)


def print_summary(records: Sequence[QueueRecord]) -> None:
    """Print totals and end-of-minute queue statistics, including empty runs."""
    statuses = Counter(record["current_status"] for record in records)
    average_queue = (
        sum(record["queue_count"] for record in records) / len(records) if records else 0.0
    )
    print(f"Total arrivals: {sum(record['arrivals'] for record in records)}")
    print(f"Total actually served: {sum(record['served'] for record in records)}")
    print(f"Final queue: {records[-1]['queue_count'] if records else 0}")
    print(f"Maximum queue: {max((record['queue_count'] for record in records), default=0)}")
    print(f"Average queue: {average_queue:.2f}")
    for status in ("LOW", "MEDIUM", "HIGH"):
        print(f"{status} intervals: {statuses[status]}")


def main() -> None:
    """Run the default simulation, save the CSV, and print its summary."""
    records = simulate_queue()
    write_csv(records)
    print_summary(records)
    print(f"CSV output path: {DEFAULT_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
