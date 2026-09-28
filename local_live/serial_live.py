"""Read bounded ESP32 serial records and reuse the existing local predictor."""

import math
import os
import re
import time
from copy import deepcopy
from datetime import datetime, timezone
from threading import Event, Lock, Thread
from typing import Any

BAUD_RATE = 115200
FRESH_SECONDS = 5.0
RETRY_SECONDS = 2.0
MAX_LINE_BYTES = 512
WAITING_MESSAGE = "Waiting for ESP32 USB connection"
STATUS_CODES = {0: "LOW", 1: "MEDIUM", 2: "HIGH"}
TREND_CODES = {-1: "FALLING", 0: "STABLE", 1: "RISING"}
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
KEYS = {"q", "er", "xr", "ng", "avg", "wait", "status", "trend", "wifi", "cloud"}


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
    fields = {}
    for item in line.rstrip("\r\n").split("|")[1:]:
        pair = item.split("=")
        if len(pair) != 2 or pair[0] not in KEYS or pair[0] in fields:
            raise ValueError("Malformed serial telemetry fields")
        fields[pair[0]] = pair[1]
    if set(fields) != KEYS:
        raise ValueError("Missing serial telemetry fields")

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
    return {
        "telemetry": {
            "queue_count": queue, "entry_rate_per_min": number("er"),
            "exit_rate_per_min": number("xr"), "net_growth_rate_per_min": number("ng"),
            "rolling_avg_queue": number("avg"), "queue_trend": TREND_CODES[trend],
            "estimated_wait_min": number("wait"), "current_status": STATUS_CODES[status],
        },
        "wifi_connected": bool(wifi), "cloud_synced": bool(cloud),
    }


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
                 port_detector=None, predictor: Any = None) -> None:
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

    def start(self) -> None:
        """Idempotent across concurrent browser requests."""
        with self._lifecycle_lock:
            if self._thread is None:
                self._thread = Thread(target=self._run, name="esp32-serial", daemon=True)
                self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _accept_line(self, line: bytes) -> bool:
        try:
            record = parse_telemetry_line(line)
        except ValueError:
            return False
        if record is None:
            return False
        record["created_at"] = datetime.now(timezone.utc).isoformat()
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
                    if not discarding and self._accept_line(bytes(pending)):
                        last_valid = time.monotonic()
                    pending.clear()
                    discarding = False
                elif not discarding:
                    pending.append(byte)
                    if len(pending) > MAX_LINE_BYTES:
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
