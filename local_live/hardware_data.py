"""Durable local hardware telemetry storage with optional Google Sheets sync."""

from __future__ import annotations

import csv
import io
import json
import math
import os
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any
from urllib.request import Request, urlopen

SYNC_BATCH_SIZE = 50
SYNC_IDLE_SECONDS = 5.0
SYNC_RETRY_MIN_SECONDS = 10.0
SYNC_RETRY_MAX_SECONDS = 60.0
SYNC_TIMEOUT_SECONDS = 8.0

CSV_COLUMNS = (
    "row_id", "received_at_utc", "session_id", "sample_sequence",
    "queue_count", "entry_rate_per_min", "exit_rate_per_min",
    "net_growth_rate_per_min", "rolling_avg_queue", "estimated_wait_min",
    "current_status", "queue_trend", "entry_sensor", "exit_sensor",
    "accepted_entries", "accepted_exits", "ignored_empty_exits",
    "service_time_min", "wait_source", "wifi_connected", "wifi_status",
    "wifi_stage", "wifi_reason", "wifi_associated", "rssi", "wifi_channel",
    "ssid_visible", "wifi_auth", "ip_ready", "internet_state",
    "thingspeak_state", "cloud_age_sec",
)
EXPORT_COLUMNS = CSV_COLUMNS + ("google_sheets_synced",)
EVENT_COLUMNS = (
    "local_time", "event_type", "queue_count", "estimated_wait_min",
    "current_status", "queue_trend", "accepted_entries", "accepted_exits",
)


def queue_events_csv(raw_csv: bytes) -> bytes:
    """Derive event observations from a coherent raw CSV export, without writing.

    Emit one row per counter type that increases in an observed snapshot. A
    multi-event jump is represented once with its actual cumulative counters;
    intermediate times, order and queue states cannot be reconstructed. Times
    use the host's local timezone with an explicit UTC offset.

    First observations and decreases of either counter establish new baselines.
    Duplicate/out-of-order samples cannot rewind a baseline. Malformed readings
    break continuity for their session rather than inventing events across them.
    """
    reader = csv.DictReader(io.StringIO(raw_csv.decode("utf-8-sig"), newline=""))
    required = {"row_id", "received_at_utc", "session_id", "sample_sequence", *EVENT_COLUMNS[2:]}
    if not required <= set(reader.fieldnames or ()):
        raise ValueError("Queue event export requires hardware counters and sample identity")
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=EVENT_COLUMNS)
    writer.writeheader()
    previous = {}
    sequences = {}
    seen = set()

    def unsigned(value: str) -> int:
        if not value or not value.isascii() or not value.isdecimal():
            raise ValueError("Invalid hardware counter")
        number = int(value)
        if number > 0xFFFFFFFF:
            raise ValueError("Invalid hardware counter")
        return number

    for row in reader:
        session = row.get("session_id")
        row_id = row.get("row_id")
        if row_id and row_id in seen:
            continue
        if row_id:
            seen.add(row_id)
        try:
            sequence = unsigned(row["sample_sequence"])
            if not session or sequence == 0 or row_id != f"{session}:{sequence}":
                raise ValueError("Invalid sample identity")
            if sequence <= sequences.get(session, 0):
                continue
            sequences[session] = sequence
            counts = (unsigned(row["accepted_entries"]), unsigned(row["accepted_exits"]))
            queue = unsigned(row["queue_count"])
            wait = float(row["estimated_wait_min"])
            if not math.isfinite(wait) or wait < 0:
                raise ValueError("Invalid estimated wait")
            if row["current_status"] not in ("LOW", "MEDIUM", "HIGH") or row["queue_trend"] not in ("RISING", "STABLE", "FALLING"):
                raise ValueError("Invalid event labels")
            stamp = datetime.fromisoformat(row["received_at_utc"].replace("Z", "+00:00"))
            if stamp.tzinfo is None or stamp.utcoffset() is None or None in row:
                raise ValueError("Invalid event timestamp or row")
            local_time = stamp.astimezone().isoformat(sep=" ", timespec="milliseconds")
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError, OSError):
            previous.pop(session, None)
            continue
        prior = previous.get(session)
        previous[session] = counts
        if prior is None or any(current < old for current, old in zip(counts, prior)):
            continue
        for index, event_type in enumerate(("ENTRY", "EXIT")):
            if counts[index] > prior[index]:
                writer.writerow({"local_time": local_time, "event_type": event_type,
                    "queue_count": queue, "estimated_wait_min": wait,
                    "current_status": row["current_status"], "queue_trend": row["queue_trend"],
                    "accepted_entries": counts[0], "accepted_exits": counts[1]})
    return output.getvalue().encode("utf-8")



def hardware_evidence(raw_csv: bytes) -> dict[str, Any]:
    """Select the latest 1,000 valid unique raw samples, newest first.

    The input is a locked CSV snapshot from the existing store. Return original
    field values for export; never rewrite, pad or sample the underlying data.
    Tied timestamps follow append order so separate received samples survive.
    """
    reader = csv.DictReader(io.StringIO(raw_csv.decode("utf-8-sig"), newline=""))
    if not set(CSV_COLUMNS) <= set(reader.fieldnames or ()):
        raise ValueError("Hardware evidence requires the local raw CSV schema")
    samples, seen, invalid = [], set(), 0
    for position, row in enumerate(reader):
        try:
            stamp = datetime.fromisoformat(row["received_at_utc"].replace("Z", "+00:00"))
            if stamp.tzinfo is None or stamp.utcoffset() is None or None in row:
                raise ValueError("Invalid timestamp or row")
            for key in ("sample_sequence", "queue_count", "accepted_entries", "accepted_exits"):
                value = row[key]
                if not value or not value.isascii() or not value.isdecimal():
                    raise ValueError("Invalid count")
                if key != "sample_sequence" and int(value) > 0xFFFFFFFF:
                    raise ValueError("Count out of range")
            if (int(row["sample_sequence"]) < 1 or not row["session_id"]
                    or row["row_id"] != f"{row['session_id']}:{int(row['sample_sequence'])}"):
                raise ValueError("Invalid sample identity")
            for key in ("entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
                        "rolling_avg_queue", "estimated_wait_min"):
                value = float(row[key])
                if not math.isfinite(value) or (key != "net_growth_rate_per_min" and value < 0):
                    raise ValueError("Invalid numeric value")
            if row["current_status"] not in ("LOW", "MEDIUM", "HIGH") or row["queue_trend"] not in ("RISING", "STABLE", "FALLING"):
                raise ValueError("Invalid label")
            if row["row_id"] in seen:
                continue
            seen.add(row["row_id"])
            samples.append((stamp, position, {key: row[key] for key in CSV_COLUMNS}))
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
            invalid += 1
    samples.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return {"total_samples": len(samples), "invalid_rows": invalid,
            "records": [row for _, _, row in samples[:1000]]}


def default_csv_path() -> Path:
    return Path(__file__).resolve().parents[1] / "data" / "real" / "hardware_telemetry.csv"


def default_sync_ledger_path(csv_path: Path) -> Path:
    return csv_path.with_suffix(".google_synced.log")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class HardwareTelemetryStore:
    """Append-only CSV plus append-only Google sync ledger.

    Telemetry is always written locally first. Google synchronization is optional and
    never owns or mutates the source CSV.
    """

    def __init__(
        self,
        csv_path: str | os.PathLike[str] | None = None,
        *,
        ledger_path: str | os.PathLike[str] | None = None,
        webhook: str | None = None,
        sync_token: str | None = None,
        opener=urlopen,
    ) -> None:
        self.csv_path = Path(csv_path) if csv_path is not None else default_csv_path()
        self.ledger_path = (Path(ledger_path) if ledger_path is not None
                            else default_sync_ledger_path(self.csv_path))
        self.webhook = webhook if webhook is not None else os.environ.get("SMART_QUEUE_GOOGLE_SHEETS_WEBHOOK", "").strip()
        self.sync_token = sync_token if sync_token is not None else os.environ.get("SMART_QUEUE_SYNC_TOKEN", "").strip()
        self._opener = opener
        self._lock = Lock()
        self._sync_lifecycle_lock = Lock()
        self._stop = Event()
        self._sync_thread: Thread | None = None
        self._last_sync_error = False
        self._last_sync_success_at: str | None = None
        self._storage_error = False
        self._schema_error = False
        self._row_count = 0
        self._row_ids: set[str] = set()
        self._synced_ids: set[str] = set()
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        self._load_existing_state()

    def _load_existing_state(self) -> None:
        with self._lock:
            if self.csv_path.exists() and self.csv_path.stat().st_size:
                try:
                    with self.csv_path.open("r", newline="", encoding="utf-8") as handle:
                        reader = csv.DictReader(handle)
                        if tuple(reader.fieldnames or ()) != CSV_COLUMNS:
                            self._schema_error = True
                            raise ValueError("Local telemetry CSV schema does not match the current version")
                        for row in reader:
                            row_id = (row.get("row_id") or "").strip()
                            if row_id and row_id not in self._row_ids:
                                self._row_ids.add(row_id)
                                self._row_count += 1
                except Exception:
                    self._storage_error = True
            if self.ledger_path.exists():
                try:
                    for line in self.ledger_path.read_text(encoding="utf-8").splitlines():
                        row_id = line.strip()
                        if row_id:
                            self._synced_ids.add(row_id)
                except Exception:
                    self._storage_error = True

    def append_v2(self, record: dict[str, Any], *, session_id: str, sample_sequence: int) -> str:
        """Persist one validated V2 reading. Returns its deterministic host row ID."""
        diagnostics = record.get("diagnostics")
        telemetry = record.get("telemetry")
        if not isinstance(diagnostics, dict) or diagnostics.get("v") != 2 or not isinstance(telemetry, dict):
            raise ValueError("Only validated V2 telemetry can be persisted")
        row_id = f"{session_id}:{sample_sequence}"
        row = {
            "row_id": row_id,
            "received_at_utc": record.get("created_at") or _utc_now(),
            "session_id": session_id,
            "sample_sequence": sample_sequence,
            "queue_count": telemetry["queue_count"],
            "entry_rate_per_min": telemetry["entry_rate_per_min"],
            "exit_rate_per_min": telemetry["exit_rate_per_min"],
            "net_growth_rate_per_min": telemetry["net_growth_rate_per_min"],
            "rolling_avg_queue": telemetry["rolling_avg_queue"],
            "estimated_wait_min": telemetry["estimated_wait_min"],
            "current_status": telemetry["current_status"],
            "queue_trend": telemetry["queue_trend"],
            "entry_sensor": diagnostics["entry_sensor"],
            "exit_sensor": diagnostics["exit_sensor"],
            "accepted_entries": diagnostics["accepted_entries"],
            "accepted_exits": diagnostics["accepted_exits"],
            "ignored_empty_exits": diagnostics["ignored_empty_exits"],
            "service_time_min": diagnostics["service_time_min"],
            "wait_source": diagnostics["wait_source"],
            "wifi_connected": 1 if record.get("wifi_connected") else 0,
            "wifi_status": diagnostics["wifi_status"],
            "wifi_stage": diagnostics["wifi_stage"],
            "wifi_reason": diagnostics["wifi_reason"],
            "wifi_associated": diagnostics["wifi_associated"],
            "rssi": diagnostics["rssi"],
            "wifi_channel": diagnostics["wifi_channel"],
            "ssid_visible": diagnostics["ssid_visible"],
            "wifi_auth": diagnostics["wifi_auth"],
            "ip_ready": diagnostics["ip_ready"],
            "internet_state": diagnostics["internet"],
            "thingspeak_state": diagnostics["thingspeak_state"],
            "cloud_age_sec": diagnostics["cloud_age_sec"],
        }
        with self._lock:
            if self._schema_error:
                raise ValueError("Existing CSV schema is incompatible; preserving original data")
            if row_id in self._row_ids:
                return row_id
            exists = self.csv_path.exists() and self.csv_path.stat().st_size > 0
            try:
                with self.csv_path.open("a", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS, extrasaction="raise")
                    if not exists:
                        writer.writeheader()
                    writer.writerow(row)
                    handle.flush()
                    os.fsync(handle.fileno())
                self._row_ids.add(row_id)
                self._row_count += 1
                self._storage_error = False
            except Exception:
                self._storage_error = True
                raise
        return row_id

    def _read_rows_locked(self) -> list[dict[str, str]]:
        if not self.csv_path.exists() or not self.csv_path.stat().st_size:
            return []
        with self.csv_path.open("r", newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            if tuple(reader.fieldnames or ()) != CSV_COLUMNS:
                raise ValueError("Local telemetry CSV schema does not match the current version")
            return [row for row in reader if (row.get("row_id") or "") in self._row_ids]

    def history(self, *, minutes: int = 60, limit: int = 8000,
                now: datetime | None = None) -> dict[str, Any]:
        """Read actual persisted observations; skip corrupt rows without modifying them.

        Time windows are anchored to current UTC, including when USB is unplugged.
        Return the latest bounded observations, not synthetic interpolated points.
        """
        if type(minutes) is not int or minutes not in (15, 60, 240, 1440, 0):
            raise ValueError("Invalid local history range")
        if type(limit) is not int or not 1 <= limit <= 8000:
            raise ValueError("Invalid local history limit")
        end = now or datetime.now(timezone.utc)
        start = end - timedelta(minutes=minutes) if minutes else None
        with self._lock:
            rows = self._read_rows_locked()
        records, seen, invalid = [], set(), 0
        numeric = ("entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
                   "rolling_avg_queue", "estimated_wait_min")
        for row in rows:
            try:
                stamp = datetime.fromisoformat(row["received_at_utc"].replace("Z", "+00:00"))
                if stamp.tzinfo is None or stamp.utcoffset() is None:
                    raise ValueError("Timezone required")
                stamp = stamp.astimezone(timezone.utc)
                queue = int(row["queue_count"])
                if str(queue) != row["queue_count"] or not 0 <= queue <= 0xFFFFFFFF:
                    raise ValueError("Invalid queue")
                values = {key: float(row[key]) for key in numeric}
                if any(not math.isfinite(value) or (key != "net_growth_rate_per_min" and value < 0)
                       for key, value in values.items()):
                    raise ValueError("Invalid numeric value")
                if row["current_status"] not in ("LOW", "MEDIUM", "HIGH") or row["queue_trend"] not in ("RISING", "STABLE", "FALLING"):
                    raise ValueError("Invalid label")
                if not row["row_id"] or not row["session_id"]:
                    raise ValueError("Missing identity")
                if row["row_id"] in seen:
                    continue
                seen.add(row["row_id"])
                if stamp > end or (start is not None and stamp < start):
                    continue
                records.append({"entry_id": None, "row_id": row["row_id"],
                                "session_id": row["session_id"], "created_at": stamp.isoformat(),
                                "queue_count": queue, **values, "current_status": row["current_status"],
                                "queue_trend": row["queue_trend"]})
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                invalid += 1
        records.sort(key=lambda row: (row["created_at"], row["row_id"]))
        return {"records": records[-limit:], "matching_records": len(records),
                "truncated": len(records) > limit, "invalid_rows": invalid}

    def export_bytes(self) -> bytes:
        """Return the local dataset, adding current Google sync state without rewriting source data."""
        with self._lock:
            rows = self._read_rows_locked()
            synced = set(self._synced_ids)
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=EXPORT_COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow({**row, "google_sheets_synced": "true" if row["row_id"] in synced else "false"})
        return output.getvalue().encode("utf-8")

    def status(self, *, target: int = 1000) -> dict[str, Any]:
        if type(target) is not int or target <= 0:
            raise ValueError("Collection target must be positive")
        with self._lock:
            count = self._row_count
            synced_count = len(self._row_ids & self._synced_ids)
            pending = max(0, count - synced_count)
            storage_error = self._storage_error
            last_error = self._last_sync_error
            last_success = self._last_sync_success_at
            configured = bool(self.webhook)
        if not configured:
            google_status = "NOT CONFIGURED"
        elif pending == 0:
            google_status = "SYNCED"
        elif last_error:
            google_status = "OFFLINE"
        else:
            google_status = "PENDING"
        return {
            "target": target,
            "collected": count,
            "remaining": max(0, target - count),
            "progress_percent": min(100.0, count / target * 100),
            "complete": count >= target,
            "local_csv": str(self.csv_path),
            "storage_status": "ERROR" if storage_error else "OK",
            "google_sheets_status": google_status,
            "google_sheets_configured": configured,
            "synced_count": synced_count,
            "pending_sync": pending,
            "last_sync_success_at": last_success,
        }

    def _pending_rows(self, limit: int = SYNC_BATCH_SIZE) -> list[dict[str, str]]:
        with self._lock:
            rows = self._read_rows_locked()
            synced = set(self._synced_ids)
        return [row for row in rows if row["row_id"] not in synced][:limit]

    def sync_once(self) -> int:
        """Synchronize one batch. Raises on transport/protocol failure."""
        if not self.webhook:
            return 0
        if not self.sync_token:
            raise RuntimeError("Google Sheets sync token is not configured")
        rows = self._pending_rows()
        if not rows:
            with self._lock:
                self._last_sync_error = False
            return 0
        payload = json.dumps({"schema_version": 1, "sync_token": self.sync_token, "rows": rows}, allow_nan=False).encode("utf-8")
        request = Request(self.webhook, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with self._opener(request, timeout=SYNC_TIMEOUT_SECONDS) as response:
                status = getattr(response, "status", None) or getattr(response, "getcode", lambda: 200)()
                if not 200 <= int(status) < 300:
                    raise RuntimeError("Google Sheets webhook returned a non-success status")
                raw = response.read(65536)
            reply = json.loads(raw.decode("utf-8")) if raw else {}
            if not isinstance(reply, dict) or reply.get("ok") is not True:
                raise RuntimeError("Google Sheets webhook returned an invalid acknowledgement")
        except Exception:
            with self._lock:
                self._last_sync_error = True
            raise
        row_ids = [row["row_id"] for row in rows]
        with self._lock:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger_path.open("a", encoding="utf-8", newline="\n") as handle:
                for row_id in row_ids:
                    if row_id not in self._synced_ids:
                        handle.write(row_id + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            self._synced_ids.update(row_ids)
            self._last_sync_error = False
            self._last_sync_success_at = _utc_now()
        return len(row_ids)

    def start_sync(self) -> None:
        if not self.webhook:
            return
        with self._sync_lifecycle_lock:
            if self._sync_thread is None:
                self._sync_thread = Thread(target=self._sync_loop, name="google-sheets-sync", daemon=True)
                self._sync_thread.start()

    def _sync_loop(self) -> None:
        retry = SYNC_RETRY_MIN_SECONDS
        while not self._stop.is_set():
            try:
                synced = self.sync_once()
                retry = SYNC_RETRY_MIN_SECONDS
                wait = 1.0 if synced else SYNC_IDLE_SECONDS
            except Exception:
                wait = retry
                retry = min(SYNC_RETRY_MAX_SECONDS, retry * 2)
            self._stop.wait(wait)

    def close(self) -> None:
        self._stop.set()
        if self._sync_thread is not None:
            self._sync_thread.join(timeout=2)


class SessionIdentity:
    """Host-side identity used when firmware does not provide a sample/session ID."""

    def __init__(self) -> None:
        self.session_id = uuid.uuid4().hex
        self._sequence = 0
        self._lock = Lock()

    def next(self) -> tuple[str, int]:
        with self._lock:
            self._sequence += 1
            return self.session_id, self._sequence
