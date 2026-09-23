"""Dashboard rendering and routing tests without live HTTP or ML calls."""

import io
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
from unittest.mock import Mock, patch

from dashboard.app import Dashboard, make_handler, main, render_dashboard


def live_result() -> dict:
    return {
        "entry_id": 123,
        "created_at": "2026-09-24T12:00:00Z",
        "telemetry": {
            "queue_count": 7, "estimated_wait_min": 11.7, "current_status": "MEDIUM",
            "queue_trend": "RISING", "entry_rate_per_min": 1.4,
            "exit_rate_per_min": 0.6, "net_growth_rate_per_min": 0.8,
            "rolling_avg_queue": 6.2,
        },
        "prediction": {
            "predicted_status": "HIGH", "prediction_horizon_minutes": 10,
            "probabilities": {"LOW": 0.1, "MEDIUM": 0.2, "HIGH": 0.7},
        },
    }


class TestDashboard(unittest.TestCase):
    def setUp(self) -> None:
        blocker = patch("cloud.thingspeak_live.urlopen", side_effect=AssertionError("No live HTTP allowed"))
        self.http = blocker.start()
        self.addCleanup(blocker.stop)
        self.result = live_result()
        self.html = render_dashboard(self.result, "2026-09-24T17:30:00+05:30")
        self.bridge = Mock()
        self.bridge.poll.return_value = self.result
        self.dashboard = Dashboard(self.bridge)

    def test_queue_count(self) -> None:
        self.assertIn("Current queue count", self.html)
        self.assertIn('class="value">7<span', self.html)

    def test_estimated_wait(self) -> None:
        self.assertIn("Estimated wait time", self.html)
        self.assertIn('11.7<span class="unit">minutes', self.html)

    def test_current_status(self) -> None:
        self.assertIn("Current status", self.html)
        self.assertIn('class="badge medium">MEDIUM', self.html)

    def test_predicted_status(self) -> None:
        self.assertIn("AI Congestion Prediction - Next 10 Minutes", self.html)
        self.assertIn('class="badge high">HIGH', self.html)

    def test_all_probabilities(self) -> None:
        for label, probability in (("LOW", "10.0%"), ("MEDIUM", "20.0%"), ("HIGH", "70.0%")):
            self.assertIn(f'{label}<strong>{probability}</strong>', self.html)

    def test_all_trends(self) -> None:
        for trend, arrow in (("RISING", "↑"), ("STABLE", "↔"), ("FALLING", "↓")):
            self.result["telemetry"]["queue_trend"] = trend
            self.assertIn(f"{arrow} {trend}", render_dashboard(self.result, "now"))

    def test_rates_and_rolling_average(self) -> None:
        for label, value in (("Entry rate", "1.40"), ("Exit rate", "0.60"),
                             ("Net growth rate", "+0.80"), ("Rolling average queue", "6.20")):
            self.assertIn(label, self.html)
            self.assertIn(f'class="value">{value}<span', self.html)

    def test_telemetry_metadata_and_refresh_time(self) -> None:
        self.assertIn("ThingSpeak entry ID: 123", self.html)
        self.assertIn("Telemetry timestamp: 2026-09-24T12:00:00Z", self.html)
        self.assertIn("Last dashboard refresh: 2026-09-24T17:30:00+05:30", self.html)

    def test_api_key_is_not_rendered_or_logged(self) -> None:
        secret = "test-only-secret"
        self.result["read_api_key"] = secret
        self.result["telemetry"]["unexpected_secret"] = secret
        with patch.dict("os.environ", {"THINGSPEAK_READ_API_KEY": secret}):
            self.assertNotIn(secret, render_dashboard(self.result, "now"))
            self.bridge.poll.side_effect = RuntimeError(f"https://example.invalid/?api_key={secret}")
            output = io.StringIO()
            with redirect_stdout(output), redirect_stderr(output):
                status, _, body = self.dashboard.response("/")
        self.assertEqual(status, 503)
        self.assertNotIn(secret, body.decode())
        self.assertNotIn(secret, output.getvalue())
        self.assertNotIn("Traceback", body.decode())

    def test_error_page_retries_after_cache_expiry(self) -> None:
        self.bridge.poll.side_effect = [TimeoutError("private details"), self.result]
        with patch("dashboard.app.time.monotonic", return_value=100) as clock:
            first = self.dashboard.response("/")
            clock.return_value = 119
            self.assertEqual(self.dashboard.response("/")[0], 503)
            self.bridge.poll.assert_called_once_with()
            clock.return_value = 120
            self.assertEqual(self.dashboard.response("/")[0], 200)
        self.assertEqual(first[0], 503)
        self.assertIn(b"Live data is temporarily unavailable", first[2])
        self.assertIn(b'http-equiv="refresh"', first[2])
        self.assertNotIn(b"private details", first[2])
        self.assertEqual(self.bridge.poll.call_count, 2)

    def test_success_is_cached_across_tabs(self) -> None:
        with patch("dashboard.app.time.monotonic", return_value=100) as clock:
            with ThreadPoolExecutor(max_workers=4) as pool:
                responses = list(pool.map(self.dashboard.response, ["/"] * 8))
            self.assertTrue(all(response[0] == 200 for response in responses))
            self.bridge.poll.assert_called_once_with()
            clock.return_value = 119.9
            self.dashboard.response("/")
            self.bridge.poll.assert_called_once_with()
            clock.return_value = 120
            self.dashboard.response("/")
            self.assertEqual(self.bridge.poll.call_count, 2)

    def test_cache_interval_starts_after_fetch_finishes(self) -> None:
        with patch("dashboard.app.time.monotonic", side_effect=[100, 110, 129, 130, 131]):
            self.dashboard.response("/")
            self.dashboard.response("/")
            self.bridge.poll.assert_called_once_with()
            self.dashboard.response("/")
            self.assertEqual(self.bridge.poll.call_count, 2)

    def test_health_does_not_fetch(self) -> None:
        self.assertEqual(self.dashboard.response("/health"), (200, "text/plain; charset=utf-8", b"OK\n"))
        self.bridge.poll.assert_not_called()

    def test_unknown_route_does_not_fetch_or_echo_path(self) -> None:
        self.assertEqual(self.dashboard.response("/missing?api_key=test-secret"),
                         (404, "text/plain; charset=utf-8", b"Not found\n"))
        self.bridge.poll.assert_not_called()

    def test_auto_refresh_and_no_external_assets(self) -> None:
        self.assertIn('<meta http-equiv="refresh" content="20;url=/">', self.html)
        self.assertIn("<style>", self.html)
        self.assertNotIn("<script", self.html)
        self.assertNotIn("<link", self.html)
        self.assertNotIn("https://", self.html)

    def test_external_text_is_escaped(self) -> None:
        self.result["created_at"] = '<script>alert("x")</script>'
        html = render_dashboard(self.result, "now")
        self.assertNotIn('<script>', html)
        self.assertIn("&lt;script&gt;", html)

    def test_missing_probabilities(self) -> None:
        self.result["prediction"]["probabilities"] = None
        self.assertEqual(render_dashboard(self.result, "now").count("Unavailable"), 3)

    def test_malformed_result_renders_error(self) -> None:
        self.bridge.poll.return_value = {"telemetry": {}}
        self.assertEqual(self.dashboard.response("/")[0], 503)
        self.assertEqual(self.dashboard.response("/health")[0], 200)

    def test_rendering_does_not_mutate_result(self) -> None:
        before = deepcopy(self.result)
        render_dashboard(self.result, "now")
        self.assertEqual(self.result, before)

    def test_bridge_configuration_is_reused(self) -> None:
        with patch("dashboard.app.ThingSpeakLive", return_value=self.bridge) as factory:
            dashboard = Dashboard()
        factory.assert_called_once_with()
        self.assertEqual(dashboard.response("/")[0], 200)
        self.http.assert_not_called()

    def test_http_handler_returns_body_and_headers(self) -> None:
        handler_type = make_handler(self.dashboard)
        handler = object.__new__(handler_type)
        handler.path = "/"
        handler.wfile = io.BytesIO()
        handler.send_response = Mock()
        handler.send_header = Mock()
        handler.end_headers = Mock()
        handler.do_GET()
        handler.send_response.assert_called_once_with(200)
        handler.send_header.assert_any_call("Content-Type", "text/html; charset=utf-8")
        handler.send_header.assert_any_call("Content-Length", str(len(handler.wfile.getvalue())))
        handler.send_header.assert_any_call("Cache-Control", "no-store")
        self.assertIn(b"Smart Queue AIoT Dashboard", handler.wfile.getvalue())

    def test_request_logging_does_not_echo_secrets(self) -> None:
        handler = object.__new__(make_handler(self.dashboard))
        output = io.StringIO()
        with redirect_stderr(output):
            handler.log_message("GET %s", "/?api_key=test-secret")
        self.assertEqual(output.getvalue(), "")

    def test_main_defaults_and_clean_interrupt(self) -> None:
        with patch("dashboard.app.ThreadingHTTPServer") as server_class:
            server = server_class.return_value.__enter__.return_value
            server.serve_forever.side_effect = KeyboardInterrupt
            with redirect_stdout(io.StringIO()) as output:
                main()
            self.assertEqual(server_class.call_args.args[0], ("127.0.0.1", 8000))
            server_class.return_value.__exit__.assert_called_once()
        self.assertIn("Dashboard stopped", output.getvalue())
        self.http.assert_not_called()


if __name__ == "__main__":
    unittest.main()
