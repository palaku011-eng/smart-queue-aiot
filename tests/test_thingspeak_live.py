"""Test live telemetry using mocked HTTP and prediction, without real credentials."""

import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, call, patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

from cloud.thingspeak_live import (
    ThingSpeakError, ThingSpeakLive, build_url, fetch_latest_entry,
    main, parse_telemetry, print_result, watch,
    build_history_url, fetch_history, parse_history, validate_results,
)
FEATURES = [
    "queue_count", "entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
    "rolling_avg_queue", "queue_trend", "estimated_wait_min", "current_status",
]


def sample_payload() -> dict:
    """Return one complete string-valued ThingSpeak entry."""
    return {
        "entry_id": 123, "created_at": "2026-09-24T12:00:00Z",
        "field1": "7", "field2": "1.4", "field3": "0.6", "field4": "0.8",
        "field5": "6.2", "field6": "11.7", "field7": "1", "field8": "1",
    }


class TestThingSpeakLive(unittest.TestCase):
    """All network calls and predictor construction are isolated from live services."""

    def setUp(self) -> None:
        self.environment = patch.dict("os.environ", {}, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        http_patch = patch("cloud.thingspeak_live.urlopen")
        self.http = http_patch.start()
        self.addCleanup(http_patch.stop)
        model_patch = patch("cloud.thingspeak_live._create_predictor")
        self.model_class = model_patch.start()
        self.addCleanup(model_patch.stop)
        self.predictor = self.model_class.return_value
        self.prediction = {
            "predicted_status": "HIGH", "prediction_horizon_minutes": 10,
            "probabilities": {"LOW": 0.1, "MEDIUM": 0.2, "HIGH": 0.7},
        }
        self.predictor.predict.return_value = self.prediction
        self.payload = sample_payload()
        self.response = self.http.return_value.__enter__.return_value
        self.response.read.return_value = json.dumps(self.payload).encode()

    def test_telemetry_only_poll_never_loads_predictor(self) -> None:
        self.model_class.side_effect = ImportError("ML blocked")
        result = ThingSpeakLive().poll_telemetry()
        self.assertEqual(result, parse_telemetry(self.payload))
        self.assertNotIn("prediction", result)
        self.model_class.assert_not_called()
        self.predictor.predict.assert_not_called()

    def test_ai_path_still_requests_lazy_predictor(self) -> None:
        self.model_class.side_effect = ImportError("ML blocked")
        bridge = ThingSpeakLive()
        with self.assertRaisesRegex(ImportError, "ML blocked"):
            bridge.poll()
        self.model_class.assert_called_once_with()
        self.assertEqual(bridge.poll_telemetry(), parse_telemetry(self.payload))

    def test_history_url_public_and_private(self) -> None:
        self.assertEqual(build_history_url(results=100),
                         "https://api.thingspeak.com/channels/3506484/feeds.json?results=100")
        url = build_history_url(99, "dummy +/&=?#", 8000)
        self.assertEqual(urlsplit(url).path, "/channels/99/feeds.json")
        self.assertEqual(parse_qs(urlsplit(url).query), {"api_key":["dummy +/&=?#"],"results":["8000"]})

    def test_history_result_validation(self) -> None:
        for valid in (1, 8000, "1", "8000", "100"):
            self.assertEqual(validate_results(valid), int(valid))
        for invalid in (True, False, 0, 8001, -1, 1.5, "1.0", "1e2", "-1", "+1", " 1", "", None):
            with self.subTest(invalid=invalid), self.assertRaises(ThingSpeakError):
                build_history_url(results=invalid)
        self.http.assert_not_called()

    def test_history_parsing_and_flat_schema(self) -> None:
        record = parse_history({"channel":{"name":"ignored"},"feeds":[self.payload]})[0]
        self.assertEqual(record, {"entry_id":123,"created_at":self.payload["created_at"],
                                  **parse_telemetry(self.payload)["telemetry"]})
        self.assertEqual(record["queue_count"],7)
        self.assertEqual(record["current_status"],"MEDIUM")
        self.assertEqual(record["queue_trend"],"RISING")

    def test_history_uses_same_strict_validation(self) -> None:
        for payload in ({}, {"feeds":None}, {"feeds":{}}, {"feeds":[{**self.payload,"field1":None}]},
                        {"feeds":[{**self.payload,"field2":"NaN"}]}):
            with self.subTest(payload=payload), self.assertRaises(ThingSpeakError):
                parse_history(payload)

    def test_history_sorted_by_timestamp_then_id(self) -> None:
        later = {**self.payload, "entry_id":124, "created_at":"2026-09-24T12:01:00Z"}
        self.assertEqual([row["entry_id"] for row in parse_history({"feeds":[later,self.payload]})],[123,124])

    def test_empty_history_is_empty_not_fabricated(self) -> None:
        self.response.read.return_value=b'{"feeds":[]}'
        self.assertEqual(fetch_history(results=1000),[])

    def test_history_fetch_environment_timeout_and_no_key_in_records(self) -> None:
        self.response.read.return_value=json.dumps({"channel":{"secret":"dummy-secret"},
                                                   "feeds":[{**self.payload,"api_key":"dummy-secret"}]}).encode()
        with patch.dict("os.environ",{"THINGSPEAK_CHANNEL_ID":"99","THINGSPEAK_READ_API_KEY":"dummy-secret"}):
            records=fetch_history(results=50,timeout=4)
        self.http.assert_called_once_with("https://api.thingspeak.com/channels/99/feeds.json?api_key=dummy-secret&results=50",timeout=4)
        self.assertNotIn("dummy-secret",json.dumps(records))
        self.assertEqual(len(records),1)

    def test_history_bridge_uses_config_and_never_imports_model(self) -> None:
        self.response.read.return_value=json.dumps({"feeds":[self.payload]}).encode()
        self.assertEqual(len(ThingSpeakLive(99,"dummy",3).history(500)),1)
        self.http.assert_called_once_with("https://api.thingspeak.com/channels/99/feeds.json?api_key=dummy&results=500",timeout=3)
        self.model_class.assert_not_called()

    def test_history_network_error_is_sanitized(self) -> None:
        self.http.side_effect=URLError("dummy-secret")
        with self.assertRaises(ThingSpeakError) as caught:
            fetch_history(read_api_key="dummy-secret")
        self.assertNotIn("dummy-secret",str(caught.exception))

    def test_invalid_timestamp_rejected_before_reaching_browser_or_csv(self) -> None:
        for timestamp in ("dummy-secret", "2026-09-24T12:00:00", "=HYPERLINK(1)", "<script>"):
            with self.subTest(timestamp=timestamp), self.assertRaises(ThingSpeakError) as caught:
                parse_telemetry({**self.payload,"created_at":timestamp})
            self.assertNotIn(timestamp,str(caught.exception))

    def test_prediction_reuses_already_fetched_entry(self) -> None:
        bridge=ThingSpeakLive()
        entry=bridge.poll_telemetry()
        prediction=bridge.predict_telemetry(entry)
        self.http.assert_called_once()
        self.assertEqual(prediction,self.prediction)
        self.predictor.predict.assert_called_once_with(entry["telemetry"])

    def test_public_channel_default_url(self) -> None:
        self.assertEqual(build_url(), "https://api.thingspeak.com/channels/3506484/feeds/last.json")

    def test_private_channel_url(self) -> None:
        self.assertEqual(build_url(12, "dummy"),
                         "https://api.thingspeak.com/channels/12/feeds/last.json?api_key=dummy")

    def test_key_is_url_encoded(self) -> None:
        key = "dummy +/&=?#"
        url = build_url(12, key)
        self.assertNotIn(key, url)
        self.assertEqual(parse_qs(urlsplit(url).query), {"api_key": [key]})
        self.assertEqual(urlsplit(url).fragment, "")

    def test_configuration_from_environment(self) -> None:
        with patch.dict("os.environ", {"THINGSPEAK_CHANNEL_ID": "99", "THINGSPEAK_READ_API_KEY": "dummy"}):
            fetch_latest_entry()
        self.http.assert_called_once_with(
            "https://api.thingspeak.com/channels/99/feeds/last.json?api_key=dummy", timeout=10)

    def test_invalid_channel_configuration(self) -> None:
        for value in ("", "../5", "3.5", 0, -1, True, 2.5):
            with self.subTest(value=value), self.assertRaisesRegex(ThingSpeakError, "CHANNEL_ID"):
                build_url(value)
        self.http.assert_not_called()

    def test_timeout_is_passed_to_http(self) -> None:
        self.assertEqual(fetch_latest_entry(timeout=3), self.payload)
        self.assertEqual(self.http.call_args.kwargs["timeout"], 3)

    def test_invalid_timeout(self) -> None:
        for timeout in (0, -1, True, "10", float("nan"), float("inf")):
            with self.subTest(timeout=timeout), self.assertRaisesRegex(ThingSpeakError, "timeout"):
                fetch_latest_entry(timeout=timeout)
        self.http.assert_not_called()

    def test_valid_payload_and_exact_feature_order(self) -> None:
        entry = parse_telemetry(self.payload)
        expected = {
            "queue_count": 7, "entry_rate_per_min": 1.4, "exit_rate_per_min": 0.6,
            "net_growth_rate_per_min": 0.8, "rolling_avg_queue": 6.2,
            "queue_trend": "RISING", "estimated_wait_min": 11.7, "current_status": "MEDIUM",
        }
        self.assertEqual(entry, {"entry_id": 123, "created_at": self.payload["created_at"], "telemetry": expected})
        self.assertEqual(list(entry["telemetry"]), FEATURES)
        self.assertIs(type(entry["telemetry"]["queue_count"]), int)

    def test_snapshot_excludes_minute_run_and_future_fields(self) -> None:
        entry = parse_telemetry({**self.payload, "minute": 45, "run_id": 7, "future_status": "LOW"})
        self.assertEqual(set(entry["telemetry"]), set(FEATURES))
        for field in ("minute", "run_id", "future_status"):
            self.assertNotIn(field, entry["telemetry"])

    def test_status_codes(self) -> None:
        for code, label in ((0, "LOW"), (1, "MEDIUM"), (2, "HIGH")):
            with self.subTest(code=code):
                self.assertEqual(parse_telemetry({**self.payload, "field7": str(code)})["telemetry"]["current_status"], label)

    def test_trend_codes(self) -> None:
        for code, label in ((-1, "FALLING"), (0, "STABLE"), (1, "RISING")):
            with self.subTest(code=code):
                self.assertEqual(parse_telemetry({**self.payload, "field8": str(code)})["telemetry"]["queue_trend"], label)

    def test_missing_fields_and_entry_metadata(self) -> None:
        for field in self.payload:
            payload = self.payload.copy()
            del payload[field]
            with self.subTest(field=field), self.assertRaisesRegex(ThingSpeakError, field):
                parse_telemetry(payload)

    def test_null_and_empty_fields(self) -> None:
        for field in self.payload:
            for value in (None, "", "   "):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(ThingSpeakError, field):
                    parse_telemetry({**self.payload, field: value})

    def test_malformed_numeric_fields(self) -> None:
        for field in (f"field{index}" for index in range(1, 9)):
            for value in ("abc", "1_000", "1,2", [], {}, True):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(ThingSpeakError, field):
                    parse_telemetry({**self.payload, field: value})

    def test_nan_rejected(self) -> None:
        for index in range(1, 9):
            for value in ("NaN", float("nan")):
                with self.subTest(index=index, value=value), self.assertRaises(ThingSpeakError):
                    parse_telemetry({**self.payload, f"field{index}": value})

    def test_infinity_rejected(self) -> None:
        for index in range(1, 9):
            for value in ("Infinity", "-inf", "1e999", float("inf"), float("-inf")):
                with self.subTest(index=index, value=value), self.assertRaises(ThingSpeakError):
                    parse_telemetry({**self.payload, f"field{index}": value})

    def test_unexpected_status_code(self) -> None:
        for value in ("-1", "3", "0.5"):
            with self.subTest(value=value), self.assertRaisesRegex(ThingSpeakError, "field7"):
                parse_telemetry({**self.payload, "field7": value})

    def test_unexpected_trend_code(self) -> None:
        for value in ("-2", "2", "0.5"):
            with self.subTest(value=value), self.assertRaisesRegex(ThingSpeakError, "field8"):
                parse_telemetry({**self.payload, "field8": value})

    def test_negative_and_fractional_queue_rejected(self) -> None:
        for value in ("-1", "2.5", 2.5):
            with self.subTest(value=value), self.assertRaises(ThingSpeakError):
                parse_telemetry({**self.payload, "field1": value})

    def test_nonnegative_analytics_required(self) -> None:
        for field in ("field2", "field3", "field5", "field6"):
            with self.subTest(field=field), self.assertRaisesRegex(ThingSpeakError, "non-negative"):
                parse_telemetry({**self.payload, field: "-0.1"})

    def test_negative_growth_preserved_without_recomputation(self) -> None:
        telemetry = parse_telemetry({**self.payload, "field4": "-2.5e-1"})["telemetry"]
        self.assertEqual(telemetry["net_growth_rate_per_min"], -0.25)

    def test_native_numbers_are_accepted(self) -> None:
        payload = {**self.payload, "field1": 7, "field2": 1.4, "field7": 1, "field8": -1}
        self.assertEqual(parse_telemetry(payload)["telemetry"]["queue_trend"], "FALLING")

    def test_invalid_metadata_types(self) -> None:
        for field, value in (("entry_id", False), ("entry_id", 0), ("entry_id", "x"), ("created_at", [])):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ThingSpeakError, field):
                parse_telemetry({**self.payload, field: value})

    def test_non_object_payload(self) -> None:
        for payload in (None, [], 0, "text"):
            with self.subTest(payload=payload), self.assertRaisesRegex(ThingSpeakError, "JSON object"):
                parse_telemetry(payload)

    def test_prediction_called_with_snapshot_and_structured_result(self) -> None:
        result = ThingSpeakLive().poll()
        self.predictor.predict.assert_called_once_with(parse_telemetry(self.payload)["telemetry"])
        self.assertEqual(result, {**parse_telemetry(self.payload), "prediction": self.prediction})
        self.http.assert_called_once()

    def test_model_cached_across_polls(self) -> None:
        bridge = ThingSpeakLive()
        bridge.poll()
        bridge.poll()
        self.model_class.assert_called_once_with()
        self.assertEqual(self.predictor.predict.call_count, 2)

    def test_repeated_entry_skips_prediction(self) -> None:
        bridge = ThingSpeakLive(predictor=self.predictor)
        first = bridge.poll()
        self.assertIsNone(bridge.poll(first["entry_id"]))
        self.predictor.predict.assert_called_once()
        self.response.read.return_value = json.dumps({**self.payload, "entry_id": 124}).encode()
        self.assertEqual(bridge.poll(123)["entry_id"], 124)
        self.assertEqual(self.predictor.predict.call_count, 2)

    def test_invalid_payload_never_reaches_predictor(self) -> None:
        self.response.read.return_value = b'{"entry_id": 123}'
        with self.assertRaises(ThingSpeakError):
            ThingSpeakLive().poll()
        self.model_class.assert_not_called()

    def test_http_errors_are_clear_and_redacted(self) -> None:
        for code in (401, 403, 404, 429, 500):
            self.http.side_effect = HTTPError("https://example.invalid/?api_key=dummy-secret", code,
                                              "dummy-secret", {}, None)
            with self.subTest(code=code), self.assertRaisesRegex(ThingSpeakError, str(code)) as caught:
                fetch_latest_entry(read_api_key="dummy-secret")
            self.assertNotIn("dummy-secret", str(caught.exception))
            self.assertTrue(caught.exception.__suppress_context__)
            self.assertTrue(self.http.side_effect.closed)

    def test_timeout_and_network_errors(self) -> None:
        for error, message in ((TimeoutError("dummy-secret"), "timeout"),
                               (URLError(TimeoutError()), "timeout"),
                               (URLError("dummy-secret"), "network request failed"),
                               (ConnectionResetError("dummy-secret"), "network request failed")):
            self.http.side_effect = error
            with self.subTest(error=type(error)), self.assertRaisesRegex(ThingSpeakError, message) as caught:
                fetch_latest_entry()
            self.assertNotIn("dummy-secret", str(caught.exception))

    def test_invalid_json(self) -> None:
        for body in (b"not JSON dummy-secret", b"{", b"\xff"):
            self.response.read.return_value = body
            with self.subTest(body=body), self.assertRaisesRegex(ThingSpeakError, "invalid JSON"):
                fetch_latest_entry()

    def test_empty_responses(self) -> None:
        for body in (b"", b"   ", b"null", b"{}"):
            self.response.read.return_value = body
            with self.subTest(body=body), self.assertRaisesRegex(ThingSpeakError, "Empty ThingSpeak response"):
                fetch_latest_entry()

    def test_inaccessible_channel_responses(self) -> None:
        for body in (b"-1", b"0", b"[]", b'{"error":"dummy-secret"}'):
            self.response.read.return_value = body
            with self.subTest(body=body), self.assertRaisesRegex(ThingSpeakError, "inaccessible") as caught:
                fetch_latest_entry()
            self.assertNotIn("dummy-secret", str(caught.exception))

    def test_watch_retries_and_retains_last_entry(self) -> None:
        result = {**parse_telemetry(self.payload), "prediction": self.prediction}
        bridge = Mock()
        bridge.poll.side_effect = [result, ThingSpeakError("ThingSpeak network timeout"), None]
        output = io.StringIO()
        with patch("cloud.thingspeak_live.time.sleep", side_effect=[None, None, KeyboardInterrupt]) as sleep:
            with redirect_stdout(output):
                watch(bridge)
        self.assertEqual(bridge.poll.call_args_list, [call(None), call(123), call(123)])
        self.assertEqual(sleep.call_args_list, [call(20)] * 3)
        self.assertEqual(output.getvalue().count("SMART QUEUE LIVE"), 1)
        self.assertIn("network timeout", output.getvalue())
        self.assertIn("no new ThingSpeak entry", output.getvalue())
        self.assertIn("Live watch stopped", output.getvalue())

    def test_cli_one_fetch_and_clean_output(self) -> None:
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([]), 0)
        self.http.assert_called_once()
        for text in ("SMART QUEUE LIVE", "Queue: 7", "Current status: MEDIUM", "Trend: RISING",
                     "AI PREDICTION (next 10 min)", "LOW: 10.00%", "MEDIUM: 20.00%", "HIGH: 70.00%"):
            self.assertIn(text, output.getvalue())

    def test_cli_network_error_does_not_print_key(self) -> None:
        self.http.side_effect = URLError("https://example.invalid/?api_key=dummy-secret")
        output = io.StringIO()
        with patch.dict("os.environ", {"THINGSPEAK_READ_API_KEY": "dummy-secret"}), redirect_stdout(output):
            self.assertEqual(main([]), 1)
        self.assertIn("network request failed", output.getvalue())
        self.assertNotIn("dummy-secret", output.getvalue())

    def test_cli_watch_flag(self) -> None:
        with patch("cloud.thingspeak_live.watch") as watched:
            self.assertEqual(main(["--watch"]), 0)
        watched.assert_called_once()
        self.http.assert_not_called()

    def test_missing_probabilities_print_unavailable(self) -> None:
        result = {**parse_telemetry(self.payload), "prediction": {**self.prediction, "probabilities": None}}
        output = io.StringIO()
        with redirect_stdout(output):
            print_result(result)
        self.assertEqual(output.getvalue().count("unavailable"), 3)


if __name__ == "__main__":
    unittest.main()
