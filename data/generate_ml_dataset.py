"""Build supervised examples for predicting future queue status."""

import csv
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path

from simulation.queue_simulator import simulate_queue


DEFAULT_RUNS = 200
DEFAULT_DURATION_MINUTES = 120
DEFAULT_PREDICTION_HORIZON = 10
DEFAULT_START_SEED = 1000
DEFAULT_OUTPUT_PATH = Path(__file__).resolve().parent / "synthetic" / "ml_queue_dataset.csv"
FEATURE_COLUMNS = (
    "run_id", "minute", "queue_count", "entry_rate_per_min", "exit_rate_per_min",
    "net_growth_rate_per_min", "rolling_avg_queue", "queue_trend",
    "estimated_wait_min", "current_status",
)
CSV_COLUMNS = (*FEATURE_COLUMNS, "future_status")
DatasetRecord = dict[str, int | float | str]


def generate_dataset(
    num_runs: int = DEFAULT_RUNS,
    duration_minutes: int = DEFAULT_DURATION_MINUTES,
    prediction_horizon: int = DEFAULT_PREDICTION_HORIZON,
    start_seed: int = DEFAULT_START_SEED,
) -> list[DatasetRecord]:
    """Return independent runs with features at t and targets at t + horizon.

    Run IDs start at zero; each run uses seed start_seed + run_id. Features
    retain simulator precision. The last horizon records of each run cannot
    have a target and are omitted. No files are read or written here.
    """
    for name, value in (
        ("num_runs", num_runs),
        ("duration_minutes", duration_minutes),
        ("prediction_horizon", prediction_horizon),
    ):
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{name} must be an integer")
        if value <= 0:
            raise ValueError(f"{name} must be greater than 0")
    if prediction_horizon >= duration_minutes:
        raise ValueError("prediction_horizon must be less than duration_minutes")
    if isinstance(start_seed, bool) or not isinstance(start_seed, int):
        raise TypeError("start_seed must be an integer")

    samples: list[DatasetRecord] = []
    for run_id in range(num_runs):
        records = simulate_queue(duration_minutes=duration_minutes, seed=start_seed + run_id)
        for index in range(len(records) - prediction_horizon):
            current = records[index]
            samples.append({
                "run_id": run_id,
                **{field: current[field] for field in FEATURE_COLUMNS[1:]},
                "future_status": records[index + prediction_horizon]["current_status"],
            })
    return samples


def write_dataset(
    records: Iterable[DatasetRecord], output_path: str | Path = DEFAULT_OUTPUT_PATH
) -> None:
    """Write the exact dataset schema, rounding floats only for CSV output."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for record in records:
            writer.writerow({
                field: f"{value:.3f}" if isinstance(value, float) else value
                for field, value in record.items()
            })


def summarize_dataset(records: Sequence[DatasetRecord]) -> dict[str, object]:
    """Return run and sample counts plus target counts and percentages."""
    counts = Counter(record["future_status"] for record in records)
    total = len(records)
    labels = ("LOW", "MEDIUM", "HIGH")
    return {
        "simulation_runs": len({record["run_id"] for record in records}),
        "samples_generated": total,
        "target_counts": {label: counts[label] for label in labels},
        "target_percentages": {
            label: 100 * counts[label] / total if total else 0.0 for label in labels
        },
    }


def main() -> None:
    """Generate the default dataset, save it, and print target statistics."""
    records = generate_dataset()
    write_dataset(records)
    summary = summarize_dataset(records)
    print(f"Simulation runs: {summary['simulation_runs']}")
    print(f"Samples generated: {summary['samples_generated']}")
    print(f"Prediction horizon: {DEFAULT_PREDICTION_HORIZON} minutes")
    for label in ("LOW", "MEDIUM", "HIGH"):
        count = summary["target_counts"][label]
        percentage = summary["target_percentages"][label]
        print(f"{label} targets: {count} ({percentage:.2f}%)")
    print(f"Output CSV path: {DEFAULT_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
