"""Read bounded ESP32 serial records and reuse the existing local predictor."""

import math
import os
import re
import time
from copy import deepcopy
from datetime import datetime, timezone
from threading import Event, Lock, Thread
from typing import Any

from local_live.hardware_data import HardwareTelemetryStore, SessionIdentity

BAUD_RATE = 115200
FRESH_SECONDS = 5.0
RETRY_SECONDS = 2.0
MAX_LINE_BYTES = 1024  # Includes the terminating newline on the wire.
WAITING_MESSAGE = "Waiting for ESP32 USB connection"
STATUS_CODES = {0: "LOW", 1: "MEDIUM", 2: "HIGH"}
TREND_CODES = {-1: "FALLING", 0: "STABLE", 1: "RISING"}
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
KEYS = {"q", "er", "xr", "ng", "avg", "wait", "status", "trend", "wifi", "cloud"}
V2_INTEGER_RANGES = {
    "v": (2, 2), "entry_sensor": (0, 1), "exit_sensor": (0, 1),
    "accepted_entries": (0, 0xFFFFFFFF), "accepted_exits": (0, 0xFFFFFFFF),
    "ignored_empty_exits": (0, 0xFFFFFFFF), "wait_source": (0, 1),
    "wifi_stage": (0, 7), "wifi_reason": (0, 255), "wifi_associated": (0, 1),
    "rssi": (-127, 0), "wifi_channel": (0, 14), "ssid_visible": (-1, 1),
    "wifi_auth": (-1, 16),  # ESP32 Arduino 3.3.11 wifi_auth_mode_t, excluding MAX.
    "ip_ready": (0, 1), "internet": (0, 2), "thingspeak_state": (0, 2),
    "cloud_age_sec": (-1, 0xFFFFFFFF),
}
V2_KEYS = KEYS | set(V2_INTEGER_RANGES) | {"wifi_status", "service_time_min"}
WIFI_STATUS_CODES = {0, 1, 2, 3, 4, 5, 6, 254, 255}


def parse_telemetry_line(line: bytes | str) -> dict | None:
    """Ignore diagnostics; reject malformed SQ records without echoing their text."""
    if not isinstance(line, (bytes, str)):
        raise ValueError("Serial line must be bytes or text")
    if not line.startswith(b"SQ|" if isinstance(line, bytes) else "SQ|"):
        return None
    if len(line) > MAX_LINE_BYTES:
        raise ValueError("Serial telemetry line is too long")
    if isinstance(line, bytes):
        try:
            line = line.decode("ascii")
        except UnicodeDecodeError:
            raise ValueError("Serial telemetry must be ASCII") from None
    elif not line.isascii():
        raise ValueError("Serial telemetry must be ASCII")
    fields = {}
    for item in line.rstrip("\r\n").split("|")[1:]:
        pair = item.split("=")
        if len(pair) != 2 or pair[0] not in V2_KEYS or pair[0] in fields:
            raise ValueError("Malformed serial telemetry fields")
        fields[pair[0]] = pair[1]
    expected = V2_KEYS if "v" in fields else KEYS
    if set(fields) != expected:
        raise ValueError("Missing or unexpected serial telemetry fields")
    if "v" in fields and fields["v"] != "2":
        raise ValueError("Unsupported serial telemetry version")

    def integer(key: str) -> int:
        if not re.fullmatch(r"-?[0-9]{1,10}", fields[key]):
            raise ValueError(f"Serial {key} must be an integer")
        return int(fields[key])

    def number(key: str) -> float:
        value = fields[key]
        if not NUMBER.fullmatch(value):
            raise ValueError(f"Serial {key} must be a finite number")
        result = float(value)
        if not math.isfinite(result) or (key != "ng" and result < 0):
            raise ValueError(f"Serial {key} is outside its allowed range")
        return result

    queue = integer("q")
    status, trend = integer("status"), integer("trend")
    wifi, cloud = integer("wifi"), integer("cloud")
    if not 0 <= queue <= 0xFFFFFFFF:
        raise ValueError("Serial q must be a non-negative uint32")
    if status not in STATUS_CODES or trend not in TREND_CODES:
        raise ValueError("Invalid serial status or trend code")
    if wifi not in (0, 1) or cloud not in (0, 1):
        raise ValueError("Serial connectivity flags must be 0 or 1")
    result = {
        "telemetry": {
            "queue_count": queue, "entry_rate_per_min": number("er"),
            "exit_rate_per_min": number("xr"), "net_growth_rate_per_min": number("ng"),
            "rolling_avg_queue": number("avg"), "queue_trend": TREND_CODES[trend],
            "estimated_wait_min": number("wait"), "current_status": STATUS_CODES[status],
        },
        "wifi_connected": bool(wifi), "cloud_synced": bool(cloud),
    }
    if "v" in fields:
        diagnostics = {}
        for key, (minimum, maximum) in V2_INTEGER_RANGES.items():
            value = integer(key)
            if not minimum <= value <= maximum:
                raise ValueError(f"Serial {key} is outside its allowed range")
            diagnostics[key] = value
        diagnostics["wifi_status"] = integer("wifi_status")
        if diagnostics["wifi_status"] not in WIFI_STATUS_CODES:
            raise ValueError("Invalid serial Wi-Fi status")
        diagnostics["service_time_min"] = number("service_time_min")
        if diagnostics["service_time_min"] <= 0:
            raise ValueError("Serial service_time_min must be positive")
        # Diagnostics never enter the eight-feature predictor input.
        result["diagnostics"] = diagnostics
    return result


def detect_port(ports=None) -> str | None:
    """Prefer a single CP210x; never guess between multiple matching devices."""
    if ports is None:
        from serial.tools import list_ports
        ports = list_ports.comports()
    ports = list(ports)
    cp210x = [port for port in ports if (port.vid, port.pid) == (0x10C4, 0xEA60)]
    candidates = cp210x or [port for port in ports if port.vid == 0x303A]
    return candidates[0].device if len(candidates) == 1 else None


def open_serial(port: str):
    """Open once with bounded reads, avoiding an intentional ESP32 reset."""
    import serial
    connection = serial.Serial(port=None, baudrate=BAUD_RATE, timeout=0.25)
    connection.dtr = False
    connection.rts = False
    connection.port = port
    connection.open()
    return connection


def _create_predictor():
    from ml.predict import QueuePredictor
    return QueuePredictor()


class SerialLive:
    """One reconnecting reader; HTTP callers only inspect its locked snapshot cache."""

    def __init__(self, port: str | None = None, *, serial_factory=None,
                 port_detector=None, predictor: Any = None, data_store=None) -> None:
        self.port = port if port is not None else os.environ.get("SMART_QUEUE_SERIAL_PORT")
        self._serial_factory = serial_factory or open_serial
        self._port_detector = port_detector or detect_port
        self._lock, self._prediction_lock, self._lifecycle_lock = Lock(), Lock(), Lock()
        self._stop = Event()
        self._thread = None
        self._connected = False
        self._latest = None
        self._received = 0.0
        self._predictor = predictor
        self._predicted_telemetry = None
        self._prediction = None
        self._next_prediction_attempt = 0.0
        self._data_store = data_store if data_store is not None else HardwareTelemetryStore()
        self._session_identity = SessionIdentity()
        self._collection_enabled = False

    def start(self) -> None:
        """Idempotent across concurrent browser requests."""
        self._collection_enabled = True
        self._data_store.start_sync()
        with self._lifecycle_lock:
            if self._thread is None:
                self._thread = Thread(target=self._run, name="esp32-serial", daemon=True)
                self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._data_store.close()

    def dataset_status(self, *, target: int = 1000) -> dict:
        """Return progress from actual locally persisted hardware rows."""
        return self._data_store.status(target=target)

    def local_csv_bytes(self) -> bytes:
        """Return the locally persisted hardware dataset for offline download."""
        return self._data_store.export_bytes()

    def local_history(self, *, minutes: int = 60, limit: int = 8000, now=None) -> dict:
        """Read persisted history without creating rows or contacting any network."""
        return self._data_store.history(minutes=minutes, limit=limit, now=now)

    def _accept_line(self, line: bytes) -> bool:
        try:
            record = parse_telemetry_line(line)
        except ValueError:
            return False
        if record is None:
            return False
        record["created_at"] = datetime.now(timezone.utc).isoformat()
        # Persistence is owned by the serial reader, never by browser polling.
        # A disk failure must not stop live queue telemetry, but it is exposed in
        # dataset_status() so the operator can see that collection needs attention.
        if self._collection_enabled and record.get("diagnostics", {}).get("v") == 2:
            session_id, sequence = self._session_identity.next()
            try:
                self._data_store.append_v2(record, session_id=session_id, sample_sequence=sequence)
            except Exception:
                pass
        with self._lock:
            self._latest = record
            self._received = time.monotonic()
            self._connected = True
        return True

    def _read_connection(self, connection) -> None:
        # Buffer partial reads; discard an oversized line through its newline.
        pending = bytearray()
        discarding = False
        last_valid = time.monotonic()
        while not self._stop.is_set():
            chunk = connection.read(256)
            for byte in chunk:
                if byte == 10:
                    if not discarding and self._accept_line(bytes(pending) + b"\n"):
                        last_valid = time.monotonic()
                    pending.clear()
                    discarding = False
                elif not discarding:
                    pending.append(byte)
                    if len(pending) >= MAX_LINE_BYTES:
                        pending.clear()
                        discarding = True
            if time.monotonic() - last_valid > FRESH_SECONDS:
                return  # Silent/unresponsive device: reconnect, without stale LIVE data.

    def _run(self) -> None:
        while not self._stop.is_set():
            connection = None
            try:
                port = self.port or self._port_detector()
                if port:
                    connection = self._serial_factory(port)
                    self._read_connection(connection)
            except Exception:
                # Missing pyserial, denied/busy COM port, unplug, or detection failure.
                # Never log arbitrary device diagnostics or exception text.
                pass
            finally:
                with self._lock:
                    self._connected = False
                if connection is not None:
                    try:
                        connection.close()
                    except Exception:
                        pass
            self._stop.wait(RETRY_SECONDS)

    def latest(self, *, predict: bool = True) -> dict:
        """Keep ML failures separate from telemetry; never hold the reader lock for ML."""
        with self._lock:
            record = deepcopy(self._latest) if self._latest is not None else {}
            received = self._received
            connected = self._connected
        age = max(0.0, time.monotonic() - received) if record else None
        ok = connected and age is not None and age <= FRESH_SECONDS
        prediction = None
        if ok and predict:
            with self._prediction_lock:
                telemetry = record["telemetry"]
                if self._predicted_telemetry == telemetry:
                    prediction = deepcopy(self._prediction)
                elif time.monotonic() >= self._next_prediction_attempt:
                    try:
                        if self._predictor is None:
                            self._predictor = _create_predictor()
                        prediction = self._predictor.predict(deepcopy(telemetry))
                        self._prediction = deepcopy(prediction)
                        self._predicted_telemetry = deepcopy(telemetry)
                    except Exception:
                        self._next_prediction_attempt = time.monotonic() + 20
            # Model loading can be slow: do not mark a disconnected/aged record LIVE.
            age = max(0.0, time.monotonic() - received)
            with self._lock:
                ok = self._connected and age <= FRESH_SECONDS
            if not ok:
                prediction = None
        return {
            **record, "ok": ok, "age_seconds": age, "prediction": prediction,
            "error": None if ok else WAITING_MESSAGE,
        }
