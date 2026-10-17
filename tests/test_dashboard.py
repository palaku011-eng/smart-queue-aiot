"""Exercise the local dashboard with mocked cloud data and no internet access."""

import csv
import io
import json
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import Mock, patch

from dashboard.app import (
    CSV_COLUMNS, Dashboard, SCRIPT, collection_progress, freshness,
    main, make_handler, render_dashboard, summarize_history,
)

NOW = datetime(2026, 9, 26, 12, 0, 0, tzinfo=timezone.utc)


def live_result() -> dict:
    return {
        "entry_id": 300, "created_at": "2026-09-26T11:59:52Z",
        "telemetry": {"queue_count": 7, "estimated_wait_min": 11.7, "current_status": "MEDIUM",
                      "queue_trend": "RISING", "entry_rate_per_min": 1.4, "exit_rate_per_min": 0.6,
                      "net_growth_rate_per_min": 0.8, "rolling_avg_queue": 6.2},
        "prediction": {"predicted_status": "HIGH", "prediction_horizon_minutes": 10,
                       "probabilities": {"LOW": 0.1, "MEDIUM": 0.2, "HIGH": 0.7}},
    }


def history_records() -> list[dict]:
    sample = live_result()
    return [{"entry_id": 298 + index, "created_at": f"2026-09-26T11:59:{12+20*index:02d}Z",
             **sample["telemetry"], "queue_count": queue, "current_status": label,
             "queue_trend": trend, "estimated_wait_min": float(index * 2)}
            for index, (queue, label, trend) in enumerate(((1,"LOW","FALLING"),
                                                         (6,"MEDIUM","STABLE"), (10,"HIGH","RISING")))]


class TestDashboard(unittest.TestCase):
    def setUp(self) -> None:
        for target, kwargs in (
            ("os.environ", {"clear": False, "values": {"SMART_QUEUE_DISABLE_ML": "0", "SMART_QUEUE_DATA_SOURCE": "cloud",
             "THINGSPEAK_CHANNEL_ID":"3506484", "SMART_QUEUE_COLLECTION_TARGET_COUNT":"1000",
             "SMART_QUEUE_COLLECTION_START_ID": "178", "THINGSPEAK_READ_API_KEY": "dummy-secret"}}),
        ):
            env = patch.dict(target, **kwargs)
            env.start()
            self.addCleanup(env.stop)
        blocker = patch("cloud.thingspeak_live.urlopen", side_effect=AssertionError("Internet forbidden"))
        self.http = blocker.start()
        self.addCleanup(blocker.stop)
        clock = patch("dashboard.app.utc_now", return_value=NOW)
        clock.start()
        self.addCleanup(clock.stop)
        self.result = live_result()
        self.bridge = Mock()
        self.bridge.poll_telemetry.return_value = self.result
        self.bridge.predict_telemetry.return_value = self.result["prediction"]
        self.bridge.history.return_value = history_records()
        self.dataset_reader = Mock()
        self.dataset_reader.dataset_status.return_value = {
            "target":1000, "collected":123, "remaining":877, "progress_percent":12.3,
            "complete":False, "storage_status":"OK", "google_sheets_status":"PENDING",
            "synced_count":100, "pending_sync":23,
        }
        self.dataset_reader.local_csv_bytes.return_value = b"row_id,queue_count,google_sheets_synced\r\nlocal:1,7,false\r\n"
        self.dashboard = Dashboard(self.bridge, local_reader=self.dataset_reader)
        self.html = render_dashboard()

    def api(self, path="/api/live") -> tuple[int, dict]:
        status, content_type, body = self.dashboard.response(path)
        self.assertTrue(content_type.startswith("application/json"))
        return status, json.loads(body)

    def test_main_dashboard_branding_and_no_fetch(self) -> None:
        status, _, body = self.dashboard.response("/")
        self.assertEqual(status, 200)
        for text in ("Smart Queue AIoT Control Center", "SMART QUEUE \u00b7 LIVE AIoT SYSTEM",
                     "Real-time hardware telemetry and congestion intelligence"):
            self.assertIn(text, body.decode())
        self.bridge.poll_telemetry.assert_not_called()
        self.bridge.history.assert_not_called()

    def test_live_status_section(self) -> None:
        for text in ("Live system status", "Cloud", "ThingSpeak", "Last update age", "Local USB", "Channel", "Latest cloud entry"):
            self.assertIn(text, self.html)
        self.assertNotIn('class="badge live">LIVE', self.html)

    def test_live_json_and_metrics(self) -> None:
        status, data = self.api()
        self.assertEqual(status, 200)
        self.assertEqual(data["telemetry"], self.result["telemetry"])
        self.assertEqual(data["entry_id"], 300)
        self.assertEqual(data["created_at"], self.result["created_at"])
        self.assertEqual(data["channel_id"], 3506484)
        self.assertEqual(data["refresh_seconds"], 20)
        self.assertEqual(data["prediction"], self.result["prediction"])
        self.bridge.predict_telemetry.assert_called_once()
        self.http.assert_not_called()

    def test_live_freshness(self) -> None:
        _, data = self.api()
        self.assertEqual(data["cloud_status"], "LIVE")
        self.assertEqual(data["thingspeak_status"], "CONNECTED")
        self.assertEqual(data["telemetry_age_seconds"], 8)

    def test_stale_boundary(self) -> None:
        for seconds, expected in ((0, "LIVE"), (60, "LIVE"), (60.001, "STALE"), (80, "STALE")):
            timestamp = (NOW - timedelta(seconds=seconds)).isoformat()
            self.assertEqual(freshness(timestamp, True, NOW)[0], expected)

    def test_unknown_and_future_timestamps_never_live(self) -> None:
        for timestamp in (None, "invalid", (NOW + timedelta(seconds=1)).isoformat()):
            self.assertEqual(freshness(timestamp, True, NOW), ("STALE", None))

    def test_cached_live_reading_ages_without_another_fetch(self) -> None:
        with patch("dashboard.app.time.monotonic", return_value=100):
            self.api()
            with patch("dashboard.app.utc_now", return_value=NOW+timedelta(seconds=100)):
                _, data = self.api()
        self.assertEqual(data["cloud_status"], "STALE")
        self.bridge.poll_telemetry.assert_called_once()

    def test_offline_keeps_last_success_and_retries(self) -> None:
        self.bridge.poll_telemetry.side_effect = [self.result, TimeoutError("dummy-secret"), self.result]
        with patch("dashboard.app.time.monotonic", return_value=100) as clock:
            self.api()
            clock.return_value = 120
            status, data = self.api()
            self.assertEqual(status, 503)
            self.assertEqual(data["cloud_status"], "OFFLINE")
            self.assertEqual(data["telemetry"], self.result["telemetry"])
            self.assertIsNone(data["prediction"])
            self.assertNotIn("dummy-secret", json.dumps(data))
            clock.return_value = 139
            self.api()
            self.assertEqual(self.bridge.poll_telemetry.call_count, 2)
            clock.return_value = 140
            self.assertEqual(self.api()[0], 200)

    def test_initial_failure_has_no_fabricated_values(self) -> None:
        self.bridge.poll_telemetry.side_effect = RuntimeError("dummy-secret")
        status, data = self.api()
        self.assertEqual(status, 503)
        self.assertIsNone(data["telemetry"])
        self.assertIsNone(data["entry_id"])
        self.assertEqual(data["collection"]["collected"], 123)
        self.assertEqual(data["cloud_status"], "OFFLINE")

    def test_live_cache_across_tabs(self) -> None:
        with patch("dashboard.app.time.monotonic", return_value=100) as clock:
            with ThreadPoolExecutor(max_workers=4) as pool:
                responses = list(pool.map(self.dashboard.response, ["/api/live"]*8))
            self.assertTrue(all(response[0] == 200 for response in responses))
            self.bridge.poll_telemetry.assert_called_once_with()
            clock.return_value = 120
            self.api()
        self.assertEqual(self.bridge.poll_telemetry.call_count, 2)
        self.bridge.history.assert_not_called()

    def test_cache_interval_after_request_finishes(self) -> None:
        with patch("dashboard.app.time.monotonic", side_effect=[100,110,129,130,131]):
            self.api()
            self.api()
            self.bridge.poll_telemetry.assert_called_once()
            self.api()
        self.assertEqual(self.bridge.poll_telemetry.call_count, 2)

    def test_cloud_only_mode_never_calls_predictor(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DISABLE_ML":"1"}):
            self.dashboard = Dashboard(self.bridge)
        _, data = self.api()
        self.assertTrue(data["ml_disabled"])
        self.assertIsNone(data["prediction"])
        self.bridge.predict_telemetry.assert_not_called()
        self.assertIn('id="ai-unavailable" >', render_dashboard(True))
        for text in ("AI Congestion Forecast", "Forecast temporarily unavailable",
                     "Live IoT telemetry remains active"):
            self.assertIn(text, self.html)

    def test_model_failure_does_not_mark_cloud_offline(self) -> None:
        self.bridge.predict_telemetry.side_effect = ImportError("DLL blocked dummy-secret")
        status, data = self.api()
        self.assertEqual(status, 200)
        self.assertEqual(data["cloud_status"], "LIVE")
        self.assertEqual(data["ai_status"], "TEMPORARILY UNAVAILABLE")
        self.assertNotIn("dummy-secret", json.dumps(data))

    def test_default_ai_enabled(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"cloud"}, clear=True):
            self.dashboard = Dashboard(self.bridge)
        _, data = self.api()
        self.assertFalse(data["ml_disabled"])
        self.assertEqual(data["ai_status"], "ACTIVE")
        self.assertEqual(data["prediction"]["probabilities"], {"LOW":0.1,"MEDIUM":0.2,"HIGH":0.7})

    def test_progress_math(self) -> None:
        progress = collection_progress(300,178)
        self.assertEqual(progress["collected"], 123)
        self.assertEqual(progress["remaining"], 877)
        self.assertEqual(progress["progress_percent"], 12.3)
        self.assertFalse(progress["complete"])
        local = self.api()[1]["collection"]
        self.assertEqual(local["collected"], 123)
        self.assertEqual(local["progress_percent"], 12.3)
        self.assertIsNone(local["start_id"])
        self.assertEqual(local["google_sheets_status"], "PENDING")

    def test_collection_start_boundaries(self) -> None:
        for latest, expected in ((177,0),(178,1),(179,2)):
            self.assertEqual(collection_progress(latest,178)["collected"],expected)
        self.assertIsNone(collection_progress(300,None)["collected"])
        self.assertIsNone(collection_progress(None,178)["collected"])

    def test_collection_target_reached_and_exceeded(self) -> None:
        for latest in (1177,1200):
            result=collection_progress(latest,178)
            self.assertTrue(result["complete"])
            self.assertEqual(result["remaining"],0)
            self.assertEqual(result["progress_percent"],100)
        self.assertEqual(collection_progress(190,178,10)["collected"],13)
        self.assertIn("DATASET EVIDENCE", self.html)
        self.assertNotIn('id="progress"', self.html)
        self.assertNotIn("Collection progress", self.html)

    def test_collection_configuration_validation(self) -> None:
        for name in ("SMART_QUEUE_COLLECTION_START_ID", "SMART_QUEUE_COLLECTION_TARGET_COUNT", "THINGSPEAK_CHANNEL_ID"):
            for value in ("0","-1","dummy-secret","1.5"):
                with patch.dict("os.environ", {name:value}), self.assertRaises(ValueError) as caught:
                    Dashboard(self.bridge)
                self.assertNotIn(value, str(caught.exception))

    def test_history_default_and_summary(self) -> None:
        status,data=self.api("/api/history")
        self.assertEqual(status,200)
        self.bridge.history.assert_called_once_with(100)
        self.assertEqual(data["loaded"],3)
        self.assertEqual(data["records"],history_records())
        self.assertEqual(data["summary"]["maximum_queue"],10)
        self.assertEqual(data["summary"]["minimum_queue"],1)
        self.assertAlmostEqual(data["summary"]["average_queue"],17/3)
        self.assertEqual(data["summary"]["average_estimated_wait"],2)
        self.assertEqual(data["summary"]["maximum_estimated_wait"],4)
        self.assertAlmostEqual(data["summary"]["average_entry_rate"],1.4)
        self.assertAlmostEqual(data["summary"]["average_exit_rate"],0.6)
        for field in ("status_distribution","trend_distribution"):
            for value in data["summary"][field].values():
                self.assertEqual(value["count"],1)
                self.assertAlmostEqual(value["percent"],100/3)

    def test_empty_history_has_no_fake_rows(self) -> None:
        self.bridge.history.return_value=[]
        _,data=self.api("/api/history?results=1000")
        self.assertEqual(data["records"],[])
        self.assertEqual(data["loaded"],0)
        self.assertIsNone(data["summary"]["average_queue"])
        self.assertEqual(data["summary"]["status_distribution"]["LOW"]["percent"],0)

    def test_history_range_limits(self) -> None:
        for count in (1,8000):
            self.assertEqual(self.api(f"/api/history?results={count}")[0],200)
            self.bridge.history.assert_called_with(count)

    def test_invalid_history_queries_rejected_without_fetch(self) -> None:
        for query in ("results=0","results=8001","results=-1","results=1.5","results=abc","results=",
                      "results=+2","results=1&results=2","results=2&api_key=dummy-secret"):
            for route in ("/api/history","/download.csv"):
                status, data=self.api(f"{route}?{query}")
                self.assertEqual(status,400,query)
                self.assertNotIn("dummy-secret",json.dumps(data))
        self.bridge.history.assert_not_called()

    def test_history_cache_independent_of_live(self) -> None:
        with patch("dashboard.app.time.monotonic",return_value=100) as clock:
            self.api("/api/history")
            self.api("/api/history")
            self.api()
            self.bridge.history.assert_called_once_with(100)
            self.api("/api/history?results=50")
            clock.return_value=120
            self.api("/api/history")
        self.assertEqual(self.bridge.history.call_count,3)

    def test_history_cache_bounded(self) -> None:
        for count in range(1,12):
            self.api(f"/api/history?results={count}")
        self.assertLessEqual(len(self.dashboard._history_cache),6)

    def test_history_failure_does_not_leak_secrets(self) -> None:
        self.bridge.history.side_effect=RuntimeError("url?api_key=dummy-secret")
        for route in ("/api/history","/download.csv?results=100"):
            status, data=self.api(route)
            self.assertEqual(status,503)
            self.assertNotIn("dummy-secret",json.dumps(data))
            self.assertNotIn("Traceback",json.dumps(data))

    def test_csv_headers_and_real_values(self) -> None:
        status,content_type,body=self.dashboard.response("/download.csv?results=1000")
        self.assertEqual(status,200)
        self.assertTrue(content_type.startswith("text/csv"))
        reader=csv.DictReader(io.StringIO(body.decode()))
        self.assertEqual(reader.fieldnames,list(CSV_COLUMNS))
        rows=list(reader)
        self.assertEqual(len(rows),3)
        self.assertEqual(rows[0]["queue_count"],"1")
        self.assertEqual(rows[2]["current_status"],"HIGH")
        self.assertEqual(rows[2]["queue_trend"],"RISING")
        self.assertNotIn(b"dummy-secret",body)

    def test_whitelisted_data_excludes_extra_keys(self) -> None:
        self.result["read_api_key"]="dummy-secret"
        self.result["telemetry"]["secret"]="dummy-secret"
        self.bridge.history.return_value[0]["api_key"]="dummy-secret"
        for route in ("/", "/api/live", "/api/history", "/download.csv", "/download-local.csv"):
            self.assertNotIn(b"dummy-secret",self.dashboard.response(route)[2])

    def test_health_and_unknown_paths_do_not_fetch(self) -> None:
        self.assertEqual(self.dashboard.response("/health"),(200,"text/plain; charset=utf-8",b"OK\n"))
        self.assertEqual(self.dashboard.response("/missing?api_key=dummy-secret"),(404,"text/plain; charset=utf-8",b"Not found\n"))
        self.bridge.poll_telemetry.assert_not_called()
        self.bridge.history.assert_not_called()

    def test_controls_charts_table_and_evidence_present(self) -> None:
        for text in ("Refresh Now","Pause Live Updates","Resume Live Updates","Refresh History",
                     "REAL DATA EXPORT","Download Queue Events CSV","Download Raw Hardware CSV","REAL CLOUD DATA EXPORT",
                     "Download Latest 100 CSV","Download Latest 500 CSV",
                     "Download Latest 1000 CSV","Download Loaded History CSV","SESSION ANALYTICS",
                     "PHASE-2 VERIFICATION","SYSTEM ARCHITECTURE","HOW THE SYSTEM IS THINKING",
                     "Current telemetry interpretation","not AI predictions","Recent observations"):
            self.assertIn(text,self.html)
        for chart in ("queue-chart","wait-chart","rate-chart","status-chart"):
            self.assertIn(f'<canvas id="{chart}"',self.html)
        for size in (50,100,250,500,1000):
            self.assertIn(f'Last {size}',self.html)
        for size in (10,25,50):
            self.assertIn(f'<option>{size}</option>',self.html)

    def test_in_place_updates_and_no_external_assets(self) -> None:
        self.assertNotIn('http-equiv="refresh"',self.html)
        self.assertNotIn('<script src=',self.html)
        self.assertNotIn('<link',self.html)
        self.assertNotIn('api.thingspeak.com',self.html)
        self.assertNotIn('Math.random',self.html)
        self.assertIn('const REFRESH_MS = 20000',SCRIPT)
        self.assertIn("fetch(url",SCRIPT)
        self.assertIn("toLocaleString()",SCRIPT)
        self.assertIn("prefers-reduced-motion",self.html)
        self.assertNotIn('innerHTML',SCRIPT)

    def test_html_ids_unique_and_js_targets_exist(self) -> None:
        class IDs(HTMLParser):
            def __init__(self):
                super().__init__();self.ids=[]
            def handle_starttag(self,tag,attrs):
                self.ids.extend(value for name,value in attrs if name=='id')
        parser=IDs();parser.feed(self.html)
        self.assertEqual(len(parser.ids),len(set(parser.ids)))
        import re
        for name in re.findall(r"\$\('([^']+)'\)",SCRIPT):
            self.assertIn(name,parser.ids)


    def test_initial_shell_has_no_hardcoded_telemetry_or_collection_values(self) -> None:
        import re
        for field in self.result["telemetry"]:
            match = re.search(r'id="' + field + r'"[^>]*>([^<]*)<', self.html)
            self.assertIsNotNone(match, field)
            self.assertIn(match.group(1), ("—", "UNKNOWN"))
        for field in ("collected", "pending-sync", "collection-summary"):
            self.assertIn(f'id="{field}">&mdash;<', self.html)
        self.assertNotIn("178", self.html)
        self.assertNotIn("dummy-secret", self.html)
        self.assertNotIn("dummy-secret", SCRIPT)
        self.assertIn("historyRows=[]", SCRIPT)

    def test_compact_workspace_and_closed_technical_details(self) -> None:
        class Layout(HTMLParser):
            def __init__(self):
                super().__init__()
                self.details = False
                self.technical_ids = set()
                self.panels = []
                self.card_count = 0
            def handle_starttag(self, tag, attrs):
                attrs = dict(attrs)
                if tag == "details":
                    self.details = True
                    assert "open" not in attrs
                if self.details and "id" in attrs:
                    self.technical_ids.add(attrs["id"])
                if attrs.get("role") == "tabpanel":
                    self.panels.append(attrs)
                if "card" in attrs.get("class", "").split():
                    self.card_count += 1
            def handle_endtag(self, tag):
                if tag == "details":
                    self.details = False
        parser = Layout()
        parser.feed(self.html)
        self.assertEqual(parser.card_count, 8)
        self.assertEqual(len(parser.panels), 4)
        self.assertEqual([panel["id"] for panel in parser.panels if "hidden" not in panel], ["queue-panel"])
        self.assertTrue({"interpretation", "session-stats", "evidence-entry", "arch-cloud"} <= parser.technical_ids)
        self.assertIn("Technical Details", self.html)
        self.assertIn("Exports real ThingSpeak hardware telemetry.", self.html)
        self.assertIn("<th>Local Time</th>", self.html)

    def test_progress_uses_local_persisted_rows_and_environment_target(self) -> None:
        reader = Mock()
        reader.dataset_status.return_value = {
            "target":20, "collected":10, "remaining":10, "progress_percent":50.0,
            "complete":False, "storage_status":"OK", "google_sheets_status":"PENDING",
            "synced_count":8, "pending_sync":2,
        }
        with patch.dict("os.environ", {"SMART_QUEUE_COLLECTION_START_ID":"291",
                                       "SMART_QUEUE_COLLECTION_TARGET_COUNT":"20"}):
            dashboard = Dashboard(self.bridge, local_reader=reader)
        _, data = dashboard.live()
        self.assertEqual(data["entry_id"], 300)
        self.assertEqual(data["collection"], {
            "start_id":None, "target":20, "collected":10, "remaining":10,
            "progress_percent":50.0, "complete":False, "storage_status":"OK",
            "google_sheets_status":"PENDING", "synced_count":8, "pending_sync":2,
        })

    def test_csv_uses_cloud_http_and_parser_without_padding_missing_rows(self) -> None:
        from cloud.thingspeak_live import ThingSpeakLive
        payload = {"entry_id":321, "created_at":NOW.isoformat(), "field1":"12",
                   "field2":"2.5", "field3":"1.0", "field4":"1.5", "field5":"11.5",
                   "field6":"12.0", "field7":"2", "field8":"1"}
        self.http.side_effect = None
        self.http.return_value = io.BytesIO(json.dumps({"feeds":[payload]}).encode())
        dashboard = Dashboard(ThingSpeakLive())
        status, _, body = dashboard.response("/download.csv?results=1000")
        self.assertEqual(status, 200)
        rows = list(csv.DictReader(io.StringIO(body.decode())))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["entry_id"], "321")
        self.assertEqual(rows[0]["queue_count"], "12")
        self.assertEqual(rows[0]["current_status"], "HIGH")
        self.http.assert_called_once_with(
            "https://api.thingspeak.com/channels/3506484/feeds.json?api_key=dummy-secret&results=1000", timeout=10)
        self.assertNotIn(b"dummy-secret", body)


    def local_reader(self, **overrides):
        result = {"ok":True, "telemetry":self.result["telemetry"],
                  "prediction":self.result["prediction"], "created_at":self.result["created_at"],
                  "age_seconds":0.5, "wifi_connected":False, "cloud_synced":False}
        reader = Mock()
        reader.latest.return_value = {**result, **overrides}
        reader.dataset_status.return_value = {
            "target":1000, "collected":0, "remaining":1000, "progress_percent":0.0,
            "complete":False, "storage_status":"OK", "google_sheets_status":"NOT CONFIGURED",
            "synced_count":0, "pending_sync":0,
        }
        reader.local_csv_bytes.return_value = b"row_id,google_sheets_synced\r\n"
        return reader

    def test_local_mode_works_without_wifi_cloud_or_secrets(self) -> None:
        reader = self.local_reader()
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"local"}, clear=True):
            dashboard = Dashboard(self.bridge, local_reader=reader)
        status, data = dashboard.live()
        self.assertEqual(status, 200)
        self.assertEqual(data["data_source"], "LOCAL USB")
        self.assertEqual(data["telemetry"], self.result["telemetry"])
        self.assertEqual(data["prediction"], self.result["prediction"])
        self.assertEqual(data["cloud_status"], "LIVE")
        self.assertTrue(data["esp32_connected"])
        self.assertFalse(data["wifi_connected"])
        self.assertFalse(data["cloud_synced"])
        self.assertIsNone(data["entry_id"])
        self.assertEqual(data["collection"]["collected"], 0)
        self.assertEqual(data["collection"]["google_sheets_status"], "NOT CONFIGURED")
        self.assertEqual(data["refresh_seconds"], 2)
        self.assertEqual(dashboard.response("/api/history")[0], 503)
        self.assertEqual(dashboard.response("/download.csv")[0], 503)
        self.assertEqual(dashboard.response("/download-local.csv")[0], 200)
        self.bridge.poll_telemetry.assert_not_called()
        self.bridge.history.assert_not_called()
        self.bridge.predict_telemetry.assert_not_called()
        self.http.assert_not_called()

    def test_local_mode_ignores_unused_invalid_cloud_configuration(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"local",
                                       "THINGSPEAK_CHANNEL_ID":"not-configured"}):
            dashboard = Dashboard(self.bridge, local_reader=self.local_reader())
        self.assertEqual(dashboard.live()[0], 200)

    def test_auto_invalid_cloud_settings_do_not_break_usb(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"auto",
                                       "THINGSPEAK_CHANNEL_ID":"not-configured"}):
            dashboard = Dashboard(self.bridge, local_reader=self.local_reader())
        status, data = dashboard.live()
        self.assertEqual(status, 200)
        self.assertEqual(data["data_source"], "LOCAL USB")
        self.assertFalse(dashboard._cloud_available)
        self.bridge.poll_telemetry.assert_not_called()

    def test_cloud_mode_does_not_start_serial_reader(self) -> None:
        reader = self.local_reader()
        dashboard = Dashboard(self.bridge, local_reader=reader)
        status, data = dashboard.live()
        self.assertEqual(status, 200)
        self.assertEqual(data["data_source"], "THINGSPEAK")
        reader.start.assert_not_called()
        reader.latest.assert_not_called()

    def test_auto_prefers_fresh_usb_even_when_cloud_is_broken(self) -> None:
        self.bridge.poll_telemetry.side_effect = OSError("secret network failure")
        reader = self.local_reader()
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"auto"}):
            dashboard = Dashboard(self.bridge, local_reader=reader)
        self.assertEqual(dashboard.live()[1]["data_source"], "LOCAL USB")
        self.bridge.poll_telemetry.assert_not_called()

    def test_auto_falls_back_to_cloud_then_resumes_usb(self) -> None:
        reader = self.local_reader(ok=False)
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"auto"}):
            dashboard = Dashboard(self.bridge, local_reader=reader)
        self.assertEqual(dashboard.live()[1]["data_source"], "THINGSPEAK")
        reader.latest.return_value["ok"] = True
        self.assertEqual(dashboard.live()[1]["data_source"], "LOCAL USB")
        self.bridge.poll_telemetry.assert_called_once()

    def test_default_auto_waits_when_no_usb_or_cloud_configuration(self) -> None:
        reader = self.local_reader(ok=False, telemetry=None, prediction=None, created_at=None)
        with patch.dict("os.environ", {}, clear=True):
            dashboard = Dashboard(self.bridge, local_reader=reader)
        self.assertEqual(dashboard.source_mode, "auto")
        status, data = dashboard.live()
        self.assertEqual(status, 503)
        self.assertEqual(data["error"], "Waiting for ESP32 USB connection")
        self.assertIsNone(data["telemetry"])
        self.assertEqual(dashboard.response("/health")[0], 200)
        self.bridge.poll_telemetry.assert_not_called()

    def test_disconnected_usb_retains_last_values_without_live_or_prediction(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"local"}):
            reader = self.local_reader(ok=False)
            dashboard = Dashboard(self.bridge, local_reader=reader)
        status, data = dashboard.live()
        self.assertEqual(status, 503)
        self.assertFalse(data["esp32_connected"])
        self.assertEqual(data["cloud_status"], "OFFLINE")
        self.assertIsNone(data["prediction"])
        self.assertEqual(data["telemetry"], self.result["telemetry"])
        self.assertEqual(dashboard.response("/")[0], 200)
        dashboard.close()
        reader.close.assert_called_once()

    def test_local_disable_ml_preserves_telemetry(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"local", "SMART_QUEUE_DISABLE_ML":"1"}):
            reader = self.local_reader(prediction=None)
            dashboard = Dashboard(self.bridge, local_reader=reader)
        self.assertEqual(dashboard.live()[0], 200)
        reader.latest.assert_called_once_with(predict=False)

    def test_local_connectivity_html_has_no_credentials(self) -> None:
        for label in ("DATA SOURCE:", "Local USB:", "ESP32 Wi-Fi:", "ESP32 ThingSpeak upload:",
                      "AI Congestion Prediction - Next 10 Minutes"):
            self.assertIn(label, self.html)
        self.assertNotIn("dummy-secret", self.html)

    def test_invalid_source_mode_is_rejected_without_echo(self) -> None:
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE":"dummy-secret"}):
            with self.assertRaises(ValueError) as caught:
                Dashboard(self.bridge)
        self.assertNotIn("dummy-secret", str(caught.exception))

    def test_http_attachment_headers(self) -> None:
        handler=object.__new__(make_handler(self.dashboard))
        handler.path="/download.csv?results=100"
        handler.wfile=io.BytesIO()
        handler.send_response=Mock();handler.send_header=Mock();handler.end_headers=Mock()
        handler.do_GET()
        handler.send_response.assert_called_once_with(200)
        handler.send_header.assert_any_call("Content-Disposition",'attachment; filename="smart_queue_hardware_telemetry_2026-09-26.csv"')
        handler.send_header.assert_any_call("Content-Length",str(len(handler.wfile.getvalue())))

    def test_request_logging_does_not_echo_secrets(self) -> None:
        handler=object.__new__(make_handler(self.dashboard))
        output=io.StringIO()
        with redirect_stderr(output):
            handler.log_message("GET %s","/?api_key=dummy-secret")
        self.assertEqual(output.getvalue(),"")

    def test_main_defaults_and_clean_interrupt(self) -> None:
        with patch("dashboard.app.ThreadingHTTPServer") as factory:
            factory.return_value.__enter__.return_value.serve_forever.side_effect=KeyboardInterrupt
            with redirect_stdout(io.StringIO()) as output:
                main()
            self.assertEqual(factory.call_args.args[0],("127.0.0.1",8000))
            factory.return_value.__exit__.assert_called_once()
        self.assertIn("Dashboard stopped",output.getvalue())
        self.http.assert_not_called()


    def test_cloud_only_routes_in_fresh_process_without_ml(self) -> None:
        script = r"""
import builtins, io, json, os, sys
from unittest.mock import patch
original = builtins.__import__
attempts = []
blocked = {"ml", "sklearn", "numpy", "pandas", "scipy", "joblib"}
def guard(name, *args, **kwargs):
    if name.split(".")[0] in blocked:
        attempts.append(name)
        raise ImportError("Blocked ML dependency")
    return original(name, *args, **kwargs)
builtins.__import__ = guard
os.environ["SMART_QUEUE_DISABLE_ML"]="1"
os.environ["SMART_QUEUE_DATA_SOURCE"]="cloud"
os.environ["THINGSPEAK_CHANNEL_ID"]="3506484"
os.environ["THINGSPEAK_READ_API_KEY"]="dummy-secret"
os.environ["SMART_QUEUE_COLLECTION_START_ID"]="178"
os.environ["SMART_QUEUE_COLLECTION_TARGET_COUNT"]="1000"
from dashboard.app import Dashboard
payload={"entry_id":300,"created_at":"2026-09-26T12:00:00Z","field1":"7","field2":"1.4",
         "field3":"0.6","field4":"0.8","field5":"6.2","field6":"11.7","field7":"1","field8":"1"}
def fake_http(url, **kwargs):
    body = {"feeds":[payload]} if "/feeds.json?" in url else payload
    return io.BytesIO(json.dumps(body).encode())
with patch("cloud.thingspeak_live.urlopen",side_effect=fake_http) as http:
    dashboard=Dashboard()
    for route in ("/", "/health", "/api/live", "/api/history", "/download.csv?results=100"):
        status, _, body=dashboard.response(route)
        assert status==200,(route,body)
        assert b"dummy-secret" not in body
    assert http.call_count==2
assert not attempts, attempts
assert not any(name.split(".")[0] in blocked for name in sys.modules)
"""
        result=subprocess.run([sys.executable,"-S","-c",script],cwd=Path(__file__).resolve().parents[1],
                              capture_output=True,text=True,timeout=20)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_javascript_controls_with_mocked_browser_and_responses(self) -> None:
        # Node's built-in VM is optional QA; the dashboard itself needs no Node.
        import shutil
        if shutil.which("node") is None:
            self.skipTest("Node unavailable for optional JavaScript runtime verification")
        import re
        rows=[]
        for index in range(15):
            row=deepcopy(history_records()[index%3])
            row["entry_id"]=286+index
            row["created_at"]=(NOW-timedelta(seconds=20*(15-index))).isoformat()
            rows.append(row)
        live=self.api()[1]
        data={"script":SCRIPT,"ids":re.findall(r'id="([^"]+)"',self.html),"live":live,
              "history":{"ok":True,"requested":100,"loaded":len(rows),"records":rows,
                         "summary":summarize_history(rows),"loaded_at":NOW.isoformat()}}
        harness=r"""
const vm=require('node:vm'),assert=require('node:assert/strict'),fs=require('node:fs');
const input=JSON.parse(fs.readFileSync(0,'utf8'));
let clock=0,liveFailure=false,historyFailure=false;const urls=[],blobs=[],links=[];
class Element {
 constructor(id=''){this.id=id;this.textContent='';this.className='';this.hidden=false;this.disabled=false;this.children=[];this.value='';this.events={};this.style={};this.classList={add(){},remove(){}};this.offsetWidth=500;}
 append(...items){this.children.push(...items);}replaceChildren(...items){this.children=items;}
 addEventListener(name,fn){this.events[name]=fn;}getBoundingClientRect(){return {left:0,width:500,height:245};}
 getContext(){return new Proxy({},{get:(target,key)=>target[key]||(()=>{}),set:(target,key,value)=>{target[key]=value;return true;}});}
 click(){links.push(this.href);}
 setAttribute(name,value){this[name]=value;}focus(){this.focused=true;}
}
const nodes=new Map(input.ids.map(id=>[id,new Element(id)]));
for(const id of ['queue-chart','wait-chart','rate-chart','status-chart'])nodes.get(id).nextElementSibling=new Element();
nodes.get('history-range').value='60';nodes.get('history-size').value='100';nodes.get('table-size').value='10';
const ctx={console,Date,Intl,Math,Number,String,Object,Array,Set,Promise,Blob,AbortController,
 performance:{now:()=>clock},window:{devicePixelRatio:1,addEventListener(){}},
 document:{getElementById:id=>{assert(nodes.has(id),'Missing ID '+id);return nodes.get(id);},createElement:()=>new Element()},
 setTimeout:()=>1,clearTimeout(){},setInterval:()=>1,
 URL:{createObjectURL:blob=>{blobs.push(blob);return 'blob:test';},revokeObjectURL(){}},
 fetch:async url=>{urls.push(url);if(url==='/api/live'){if(liveFailure)throw Error('network down');return {ok:true,json:async()=>input.live};}
 if(url==='/api/hardware-evidence')return {ok:!historyFailure,json:async()=>({ok:!historyFailure,total_samples:1053,records:input.evidence??[]})};
 assert(url.startsWith('/api/history?results='));return {ok:!historyFailure,json:async()=>historyFailure?{ok:false}:input.history};}
};
vm.createContext(ctx);vm.runInContext(input.script,ctx);
const settle=async()=>{for(let i=0;i<5;i++)await new Promise(resolve=>setImmediate(resolve));};
(async()=>{
 await settle();assert.equal(urls.length,2);assert.equal(nodes.get('queue_count').textContent,'7');
 assert.equal(nodes.get('cloud-state').textContent,'LIVE');assert.equal(nodes.get('collected').textContent,'123');
 assert.equal(nodes.get('prob-high').textContent,'70.0%');assert.equal(nodes.get('recent-records').children.length,10);
 nodes.get('pause-live').events.click();clock=70000;vm.runInContext('tick()',ctx);await settle();
 assert.equal(urls.length,2);assert.equal(nodes.get('cloud-state').textContent,'STALE');assert.equal(nodes.get('queue_count').textContent,'Unavailable');assert.equal(nodes.get('ai-active').hidden,true);assert.equal(nodes.get('countdown').textContent,'Live updates paused');
 nodes.get('pause-live').events.click();liveFailure=true;await nodes.get('refresh-live').events.click();
 assert.equal(nodes.get('cloud-state').textContent,'OFFLINE');assert.equal(nodes.get('queue_count').textContent,'Unavailable');
 liveFailure=false;input.live.telemetry.queue_count=9;await nodes.get('refresh-live').events.click();
 assert.equal(nodes.get('queue_count').textContent,'9');assert.equal(nodes.get('cloud-state').textContent,'LIVE');
 assert.equal(urls.filter(url=>url.includes('history')).length,2);
 nodes.get('history-size').value='50';await nodes.get('history-size').events.change();
 assert(urls.includes('/api/history?results=50&source=cloud'));
 nodes.get('table-size').value='25';nodes.get('table-size').events.change();assert.equal(nodes.get('recent-records').children.length,15);
 assert.equal(nodes.get('recent-records').children[0].children[0].textContent,300);
 assert.equal(nodes.get('recent-records').children[0].children[2].textContent,input.history.records[14].queue_count);
 assert.equal(vm.runInContext('JSON.stringify(historyRows)',ctx),JSON.stringify(input.history.records));
 for(const [id,value] of Object.entries({estimated_wait_min:'11.7',entry_rate_per_min:'1.40',exit_rate_per_min:'0.60',net_growth_rate_per_min:'+0.80',rolling_avg_queue:'6.20',current_status:'MEDIUM'}))assert.equal(nodes.get(id).textContent,value);
 assert(nodes.get('queue_trend').textContent.includes('RISING'));
 assert.equal(nodes.get('collection-summary').textContent,'123');
 input.live.collection={start_id:291,target:20,collected:10,remaining:10,progress_percent:50,complete:false};
 await nodes.get('refresh-live').events.click();
 assert.equal(nodes.get('collection-summary').textContent,'10');
 assert(!nodes.has('progress-percent'));assert(!nodes.has('target'));
 nodes.get('queue-chart').events.pointermove({clientX:200});assert.equal(nodes.get('queue-chart').nextElementSibling.hidden,false);
 assert(nodes.get('queue-chart').nextElementSibling.textContent.includes('Queue:'));
 nodes.get('status-tab').events.click();
 assert.equal(nodes.get('queue-panel').hidden,true);assert.equal(nodes.get('status-panel').hidden,false);
 assert.equal(nodes.get('status-tab')['aria-selected'],'true');
 assert.equal(typeof nodes.get('status-chart').chart.x,'function');
 nodes.get('status-chart').events.click({clientX:200});assert(nodes.get('status-chart').nextElementSibling.textContent.includes('Congestion:'));
 nodes.get('status-tab').events.keydown({key:'Home',preventDefault(){}});
 assert.equal(nodes.get('queue-panel').hidden,false);assert.equal(nodes.get('status-panel').hidden,true);
 assert.equal(nodes.get('queue-tab').focused,true);
 nodes.get('download-loaded').events.click();const csv=await blobs[0].text();assert(csv.startsWith('entry_id,created_at,queue_count,'));assert.equal(csv.trim().split('\r\n').length,16);
 historyFailure=true;await nodes.get('refresh-history').events.click();assert.equal(nodes.get('recent-records').children.length,15);
 assert(nodes.get('history-state').textContent.includes('previous 15'));
 input.live.data_source='LOCAL USB';input.live.esp32_connected=true;input.live.wifi_connected=false;
 input.live.cloud_synced=false;input.live.thingspeak_status='DISCONNECTED';input.live.refresh_seconds=2;
 input.live.freshness_seconds=5;input.live.telemetry_age_seconds=0.5;
 await nodes.get('refresh-live').events.click();
 assert.equal(nodes.get('data-source').textContent,'LOCAL USB');
 assert.equal(nodes.get('cloud-state').textContent,'LIVE');assert.equal(nodes.get('esp32-state').textContent,'CONNECTED');
 assert.equal(nodes.get('wifi-state').textContent,'OFFLINE');assert.equal(nodes.get('sync-state').textContent,'NOT CONFIRMED');
 assert.equal(nodes.get('queue_count').textContent,'9');assert.equal(nodes.get('prob-high').textContent,'70.0%');
 assert.equal(vm.runInContext('refreshMs',ctx),2000);
 assert.equal(vm.runInContext('growth(0)',ctx),'0.00');assert.equal(vm.runInContext('growth(-0.5)',ctx),'-0.50');
 assert(urls.includes('/api/history?results=8000&source=local&minutes=60'));
 assert.equal(nodes.get('cloud-history-workspace').hidden,false);
 historyFailure=false;input.history.records.forEach((r,i)=>{r.row_id='test:'+i;r.session_id='test';});
 await nodes.get('refresh-history').events.click();
 assert(nodes.get('history-state').textContent.startsWith('Local CSV:'));
 nodes.get('history-range').value='15';await nodes.get('history-range').events.change();
 assert(urls.includes('/api/history?results=8000&source=local&minutes=15'));
 nodes.get('pause-live').events.click();clock+=6000;vm.runInContext('tick()',ctx);
 assert.equal(nodes.get('ai-active').hidden,true);assert.notEqual(nodes.get('evidence-ai').textContent,'ACTIVE');
 assert.equal(nodes.get('recent-records').children.length,15);
 input.evidence=Array.from({length:53},(_,i)=>({received_at_utc:'2026-10-17T12:30:00Z',queue_count:String(53-i),estimated_wait_min:'4.0',current_status:'LOW',queue_trend:'STABLE',accepted_entries:'60',accepted_exits:'7'}));
 await nodes.get('refresh-evidence').events.click();
 assert.equal(nodes.get('raw-total').textContent,'1053');assert.equal(nodes.get('raw-records').children.length,25);
 assert.equal(nodes.get('raw-page').textContent,'Page 1 of 3');assert.equal(nodes.get('raw-prev').disabled,true);
 assert.equal(nodes.get('raw-records').children[0].children[1].textContent,'53');
 const evidenceCalls=urls.filter(u=>u==='/api/hardware-evidence').length;
 nodes.get('raw-next').events.click();assert.equal(nodes.get('raw-records').children[0].children[1].textContent,'28');
 nodes.get('raw-next').events.click();assert.equal(nodes.get('raw-records').children.length,3);assert.equal(nodes.get('raw-page').textContent,'Page 3 of 3');assert.equal(nodes.get('raw-next').disabled,true);
 nodes.get('raw-next').events.click();assert.equal(nodes.get('raw-records').children.length,3);
 nodes.get('raw-prev').events.click();assert.equal(nodes.get('raw-page').textContent,'Page 2 of 3');
 assert.equal(urls.filter(u=>u==='/api/hardware-evidence').length,evidenceCalls);
 input.evidence=[];await nodes.get('refresh-evidence').events.click();assert.equal(nodes.get('raw-page').textContent,'No samples');
 assert.equal(nodes.get('raw-prev').disabled,true);assert.equal(nodes.get('raw-next').disabled,true);
 historyFailure=true;await nodes.get('refresh-evidence').events.click();assert.equal(nodes.get('raw-total').textContent,'Unavailable');assert.equal(nodes.get('raw-page').textContent,'Unavailable');
})().catch(error=>{console.error(error);process.exitCode=1;});
"""
        result=subprocess.run(["node","-e",harness],input=json.dumps(data),encoding="utf-8",
                              capture_output=True,timeout=20)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)


if __name__ == "__main__":
    unittest.main()
