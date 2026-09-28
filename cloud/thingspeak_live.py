"""Fetch ThingSpeak queue telemetry and reuse the saved live ML predictor."""

import argparse
import json
import math
import os
import re
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from http.client import HTTPException
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen


DEFAULT_CHANNEL_ID = 3506484
DEFAULT_TIMEOUT_SECONDS = 10
WATCH_INTERVAL_SECONDS = 20
STATUS_CODES = {0: "LOW", 1: "MEDIUM", 2: "HIGH"}
TREND_CODES = {-1: "FALLING", 0: "STABLE", 1: "RISING"}
NUMERIC_FIELDS = {
    "field2": "entry_rate_per_min",
    "field3": "exit_rate_per_min",
    "field4": "net_growth_rate_per_min",
    "field5": "rolling_avg_queue",
    "field6": "estimated_wait_min",
}
NUMBER_PATTERN = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


class ThingSpeakError(ValueError):
    """A configuration, transport, or telemetry error safe to display."""


def _integer(value: Any, name: str) -> int:
    """Parse an integer without truncating fractional values or accepting bool."""
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+", value.strip()):
        try:
            return int(value.strip())
        except ValueError:
            pass
    raise ThingSpeakError(f"{name} must be an integer")


def build_url(channel_id: int | str | None = None, read_api_key: str | None = None) -> str:
    """Build the HTTPS endpoint, taking unspecified configuration from the environment."""
    if channel_id is None:
        channel_id = os.environ.get("THINGSPEAK_CHANNEL_ID", str(DEFAULT_CHANNEL_ID))
    channel = _integer(channel_id, "THINGSPEAK_CHANNEL_ID")
    if channel <= 0:
        raise ThingSpeakError("THINGSPEAK_CHANNEL_ID must be positive")
    if read_api_key is None:
        read_api_key = os.environ.get("THINGSPEAK_READ_API_KEY", "")
    if not isinstance(read_api_key, str):
        raise ThingSpeakError("THINGSPEAK_READ_API_KEY must be text")
    url = f"https://api.thingspeak.com/channels/{channel}/feeds/last.json"
    return f"{url}?{urlencode({'api_key': read_api_key})}" if read_api_key else url


def fetch_latest_entry(
    channel_id: int | str | None = None,
    read_api_key: str | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Fetch one JSON entry; never include request URLs or server text in errors."""
    return _fetch_json(build_url(channel_id, read_api_key), timeout)


def _fetch_json(url: str, timeout: float) -> dict[str, Any]:
    """Perform a server-side request with sanitized errors for both endpoints."""
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ThingSpeakError("HTTP timeout must be a finite positive number")
    try:
        with urlopen(url, timeout=timeout) as response:
            body = response.read()
    except HTTPError as error:
        error.close()  # Release error responses without deferred cleanup diagnostics.
        if error.code in (401, 403, 404):
            raise ThingSpeakError(
                f"ThingSpeak HTTP {error.code}: channel inaccessible; check channel ID and private-channel Read API Key"
            ) from None
        raise ThingSpeakError(f"ThingSpeak HTTP error: {error.code}") from None
    except TimeoutError:
        raise ThingSpeakError("ThingSpeak network timeout") from None
    except URLError as error:
        if isinstance(error.reason, TimeoutError):
            raise ThingSpeakError("ThingSpeak network timeout") from None
        raise ThingSpeakError("ThingSpeak network request failed") from None
    except (OSError, HTTPException):
        raise ThingSpeakError("ThingSpeak network request failed") from None
    if not body or not body.strip():
        raise ThingSpeakError("Empty ThingSpeak response")
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeError):
        raise ThingSpeakError("ThingSpeak returned invalid JSON") from None
    if payload is None or payload == {}:
        raise ThingSpeakError("Empty ThingSpeak response: no latest entry available")
    if not isinstance(payload, dict) or "error" in payload:
        raise ThingSpeakError("ThingSpeak channel inaccessible or response malformed; check Read API Key")
    return payload


def validate_results(results: int | str) -> int:
    """Accept only an integer count in ThingSpeak's 1..8000 range."""
    if type(results) is int:
        count = results
    elif isinstance(results, str) and re.fullmatch(r"[0-9]{1,4}", results):
        count = int(results)
    else:
        raise ThingSpeakError("results must be an integer from 1 to 8000")
    if not 1 <= count <= 8000:
        raise ThingSpeakError("results must be an integer from 1 to 8000")
    return count


def build_history_url(channel_id: int | str | None = None, read_api_key: str | None = None,
                      results: int | str = 100) -> str:
    """Build a private or public history endpoint without exposing it to browsers."""
    count = validate_results(results)
    url = build_url(channel_id, read_api_key).replace("/feeds/last.json", "/feeds.json")
    separator = "&" if "?" in url else "?"
    return f"{url}{separator}{urlencode({'results': count})}"


def parse_timestamp(value: str) -> datetime:
    """Require a timezone-aware cloud timestamp and convert it to UTC."""
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError
        return timestamp.astimezone(timezone.utc)
    except (ValueError, TypeError, AttributeError, OverflowError):
        raise ThingSpeakError("Malformed telemetry: created_at must be a valid timestamp with timezone") from None


def parse_history(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Validate every returned feed; never manufacture or silently replace bad rows."""
    if not isinstance(payload, Mapping) or not isinstance(payload.get("feeds"), list):
        raise ThingSpeakError("Malformed ThingSpeak history: expected feeds list")
    records = []
    for feed in payload["feeds"]:
        entry = parse_telemetry(feed)
        records.append({"entry_id": entry["entry_id"], "created_at": entry["created_at"], **entry["telemetry"]})
    return sorted(records, key=lambda record: (parse_timestamp(record["created_at"]), record["entry_id"]))


def fetch_history(channel_id: int | str | None = None, read_api_key: str | None = None,
                  results: int | str = 100, timeout: float = DEFAULT_TIMEOUT_SECONDS) -> list[dict[str, Any]]:
    """Fetch at most the requested real records through the shared HTTP/parser path."""
    count = validate_results(results)
    records = parse_history(_fetch_json(build_history_url(channel_id, read_api_key, count), timeout))
    return records[-count:]


def _number(value: Any, field: str) -> float:
    """Parse a finite decimal number without accepting boolean or container values."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ThingSpeakError(f"Malformed telemetry: {field} must be numeric")
    if isinstance(value, str) and not NUMBER_PATTERN.fullmatch(value.strip()):
        raise ThingSpeakError(f"Malformed telemetry: {field} must be a finite number")
    try:
        number = float(value)
    except (ValueError, OverflowError):
        raise ThingSpeakError(f"Malformed telemetry: {field} must be a finite number") from None
    if not math.isfinite(number):
        raise ThingSpeakError(f"Malformed telemetry: {field} must be a finite number")
    return number


def parse_telemetry(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Decode fields into exactly the raw ML features, preserving supplied analytics."""
    if not isinstance(payload, Mapping):
        raise ThingSpeakError("Malformed telemetry: expected a JSON object")
    for field in ("entry_id", "created_at", *(f"field{index}" for index in range(1, 9))):
        if field not in payload or payload[field] is None or (
            isinstance(payload[field], str) and not payload[field].strip()
        ):
            raise ThingSpeakError(f"Malformed telemetry: missing or empty {field}")
    entry_id = _integer(payload["entry_id"], "entry_id")
    if entry_id <= 0:
        raise ThingSpeakError("Malformed telemetry: entry_id must be positive")
    if not isinstance(payload["created_at"], str):
        raise ThingSpeakError("Malformed telemetry: created_at must be text")
    parse_timestamp(payload["created_at"])
    status = _integer(payload["field7"], "field7")
    trend = _integer(payload["field8"], "field8")
    if status not in STATUS_CODES:
        raise ThingSpeakError("Malformed telemetry: field7 status code must be 0, 1, or 2")
    if trend not in TREND_CODES:
        raise ThingSpeakError("Malformed telemetry: field8 trend code must be -1, 0, or 1")
    snapshot = {"queue_count": _integer(payload["field1"], "field1")}
    if snapshot["queue_count"] < 0:
        raise ThingSpeakError("Malformed telemetry: field1 must be non-negative")
    for field, feature in NUMERIC_FIELDS.items():
        snapshot[feature] = _number(payload[field], field)
        if field != "field4" and snapshot[feature] < 0:
            raise ThingSpeakError(f"Malformed telemetry: {field} must be non-negative")
    snapshot["queue_trend"] = TREND_CODES[trend]
    snapshot["current_status"] = STATUS_CODES[status]
    # Wire telemetry has its own schema; parsing must not import the ML stack.
    telemetry = {feature: snapshot[feature] for feature in (
        "queue_count", "entry_rate_per_min", "exit_rate_per_min",
        "net_growth_rate_per_min", "rolling_avg_queue", "queue_trend",
        "estimated_wait_min", "current_status",
    )}
    return {"entry_id": entry_id, "created_at": payload["created_at"], "telemetry": telemetry}


def _create_predictor() -> Any:
    """Load the ML dependency only when a prediction is explicitly requested."""
    from ml.predict import QueuePredictor

    return QueuePredictor()



class ThingSpeakLive:
    """Reuse a cached predictor across fetches without retaining telemetry history."""

    def __init__(self, channel_id: int | str | None = None, read_api_key: str | None = None,
                 timeout: float = DEFAULT_TIMEOUT_SECONDS, predictor: Any = None) -> None:
        self.channel_id = channel_id
        self._read_api_key = read_api_key
        self.timeout = timeout
        self._predictor = predictor

    def poll_telemetry(self) -> dict[str, Any]:
        """Fetch validated telemetry without importing or calling any ML code."""
        return parse_telemetry(fetch_latest_entry(self.channel_id, self._read_api_key, self.timeout))

    def history(self, results: int | str = 100) -> list[dict[str, Any]]:
        """Fetch history without importing the ML stack."""
        return fetch_history(self.channel_id, self._read_api_key, results, self.timeout)

    def predict_telemetry(self, entry: Mapping[str, Any]) -> dict[str, Any]:
        """Predict from an already-fetched entry without another cloud request."""
        if self._predictor is None:
            self._predictor = _create_predictor()
        return self._predictor.predict(entry["telemetry"])

    def poll(self, previous_entry_id: int | None = None) -> dict[str, Any] | None:
        """Fetch and predict once; return None for a repeated entry in watch mode."""
        entry = self.poll_telemetry()
        if entry["entry_id"] == previous_entry_id:
            return None
        return {**entry, "prediction": self.predict_telemetry(entry)}


def print_result(result: Mapping[str, Any]) -> None:
    """Print telemetry and prediction probabilities without connection credentials."""
    telemetry, prediction = result["telemetry"], result["prediction"]
    print("SMART QUEUE LIVE\n----------------")
    print(f"Entry ID: {result['entry_id']}")
    print(f"Queue: {telemetry['queue_count']}")
    for label, field in (("Entry rate", "entry_rate_per_min"), ("Exit rate", "exit_rate_per_min"),
                         ("Net growth", "net_growth_rate_per_min")):
        print(f"{label}: {telemetry[field]:.3f} people/min")
    print(f"Rolling average queue: {telemetry['rolling_avg_queue']:.3f}")
    print(f"Current status: {telemetry['current_status']}")
    print(f"Trend: {telemetry['queue_trend']}")
    print(f"Estimated wait: {telemetry['estimated_wait_min']:.3f} min")
    print(f"\nAI PREDICTION (next {prediction['prediction_horizon_minutes']} min)")
    print(f"Status: {prediction['predicted_status']}")
    probabilities = prediction["probabilities"]
    for label in ("LOW", "MEDIUM", "HIGH"):
        value = f"{probabilities[label]:.2%}" if probabilities is not None else "unavailable"
        print(f"{label}: {value}")


def watch(bridge: ThingSpeakLive) -> None:
    """Poll every 20 seconds after completion; recover from fetch errors until Ctrl+C."""
    previous_entry_id = None
    try:
        while True:
            try:
                result = bridge.poll(previous_entry_id)
                if result is None:
                    print("no new ThingSpeak entry")
                else:
                    print_result(result)
                    previous_entry_id = result["entry_id"]
            except ThingSpeakError as error:
                print(f"Error: {error}")
            time.sleep(WATCH_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\nLive watch stopped.")


def main(argv: list[str] | None = None) -> int:
    """Run a single fetch and prediction, or watch until interrupted."""
    parser = argparse.ArgumentParser(description="Predict future queue status from ThingSpeak")
    parser.add_argument("--watch", action="store_true", help="poll every 20 seconds")
    args = parser.parse_args(argv)
    bridge = ThingSpeakLive()
    try:
        if args.watch:
            watch(bridge)
        else:
            print_result(bridge.poll())
    except ThingSpeakError as error:
        print(f"Error: {error}")
        return 1
    except (OSError, ValueError):
        # Model errors are local; avoid displaying arbitrary exception content.
        print("Error: prediction failed; check the saved model and metadata.")
        return 1
    except KeyboardInterrupt:
        print("\nLive prediction stopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
