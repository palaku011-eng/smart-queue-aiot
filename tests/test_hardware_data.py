import csv
import io
import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from local_live.hardware_data import CSV_COLUMNS, EVENT_COLUMNS, HardwareTelemetryStore, hardware_evidence, queue_events_csv
from local_live.serial_live import SerialLive, parse_telemetry_line

V2 = (b"SQ|v=2|q=2|er=1.000|xr=0.500|ng=0.500|avg=2.000|wait=4.000|status=0|trend=1|wifi=1|cloud=1"
      b"|entry_sensor=0|exit_sensor=0|accepted_entries=2|accepted_exits=0|ignored_empty_exits=0"
      b"|service_time_min=2.000|wait_source=0|wifi_status=3|wifi_stage=6|wifi_reason=0|wifi_associated=1"
      b"|rssi=-48|wifi_channel=1|ssid_visible=1|wifi_auth=3|ip_ready=1|internet=1|thingspeak_state=1|cloud_age_sec=14\n")


class Reply(io.BytesIO):
    status = 200
    def __enter__(self): return self
    def __exit__(self, *args): self.close()


class TestHardwareData(unittest.TestCase):
    def make_store(self, root, **kwargs):
        kwargs.setdefault("webhook", "")
        kwargs.setdefault("sync_token", "test-token")
        csv_path = Path(root) / "hardware_telemetry.csv"
        return HardwareTelemetryStore(csv_path, ledger_path=Path(root) / "synced.log", **kwargs)

    def test_reader_persists_v2_once_per_accepted_serial_record(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            reader = SerialLive(port_detector=lambda: None, predictor=None, data_store=store)
            reader._collection_enabled = True
            self.assertTrue(reader._accept_line(V2))
            self.assertEqual(reader.dataset_status(target=1000)["collected"], 1)
            self.assertTrue(reader._accept_line(V2))
            self.assertEqual(reader.dataset_status(target=1000)["collected"], 2)
            # Browser reads only inspect memory and never create dataset rows.
            for _ in range(10):
                reader.latest(predict=False)
            self.assertEqual(reader.dataset_status(target=1000)["collected"], 2)
            reader.close()

    def test_restart_preserves_rows_and_progress_clamps(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            reader = SerialLive(port_detector=lambda: None, data_store=store)
            reader._collection_enabled = True
            for _ in range(3): reader._accept_line(V2)
            reader.close()
            reopened = self.make_store(root)
            status = reopened.status(target=2)
            self.assertEqual(status["collected"], 3)
            self.assertEqual(status["progress_percent"], 100.0)
            self.assertEqual(status["remaining"], 0)

    def test_google_failure_remains_pending_and_success_uses_ledger(self):
        with tempfile.TemporaryDirectory() as root:
            calls = []
            def failing(request, timeout):
                calls.append(request.full_url)
                raise OSError("offline")
            store = self.make_store(root, webhook="https://example.invalid/hook", opener=failing)
            reader = SerialLive(port_detector=lambda: None, data_store=store)
            reader._collection_enabled = True
            reader._accept_line(V2)
            with self.assertRaises(OSError): store.sync_once()
            self.assertEqual(store.status()["google_sheets_status"], "OFFLINE")
            self.assertEqual(store.status()["pending_sync"], 1)

            def ok(request, timeout):
                payload = json.loads(request.data.decode())
                self.assertEqual(len(payload["rows"]), 1)
                self.assertIn("row_id", payload["rows"][0])
                return Reply(b'{"ok":true}')
            store._opener = ok
            self.assertEqual(store.sync_once(), 1)
            self.assertEqual(store.status()["pending_sync"], 0)
            self.assertEqual(store.status()["google_sheets_status"], "SYNCED")
            self.assertEqual(store.sync_once(), 0)
            rows = list(csv.DictReader(io.StringIO(store.export_bytes().decode())))
            self.assertEqual(rows[0]["google_sheets_synced"], "true")
            reader.close()

    def test_no_webhook_keeps_local_collection_working(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root, webhook="")
            reader = SerialLive(port_detector=lambda: None, data_store=store)
            reader._collection_enabled = True
            reader._accept_line(V2)
            status = store.status()
            self.assertEqual(status["collected"], 1)
            self.assertEqual(status["google_sheets_status"], "NOT CONFIGURED")
            self.assertEqual(status["pending_sync"], 1)
            reader.close()


    def append_sample(self, store, sequence, stamp, session="history", **changes):
        record = parse_telemetry_line(V2)
        record["created_at"] = stamp.isoformat()
        record["telemetry"].update(changes)
        return store.append_v2(record, session_id=session, sample_sequence=sequence)

    def test_history_ranges_sorting_limits_and_restart_are_read_only(self):
        now = datetime(2026, 10, 17, 12, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            self.append_sample(store, 1, now - timedelta(hours=2))
            self.append_sample(store, 2, now - timedelta(minutes=15), queue_count=7)
            self.append_sample(store, 3, now - timedelta(seconds=1), session="second")
            original = store.csv_path.read_bytes()
            reopened = self.make_store(root)
            records = reopened.history(minutes=15, now=now)["records"]
            self.assertEqual([r["row_id"] for r in records], ["history:2", "second:3"])
            self.assertEqual(records[0]["queue_count"], 7)
            self.assertEqual(reopened.history(minutes=0, now=now)["matching_records"], 3)
            bounded = reopened.history(minutes=0, limit=1, now=now)
            self.assertTrue(bounded["truncated"])
            self.assertEqual(bounded["records"], records[-1:])
            self.assertEqual(store.csv_path.read_bytes(), original)

    def test_history_skips_malformed_rows_and_duplicate_ids_without_rewriting(self):
        now = datetime(2026, 10, 17, 12, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            self.append_sample(store, 1, now)
            row = next(csv.DictReader(io.StringIO(store.csv_path.read_text())))
            with store.csv_path.open("a", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=row.keys())
                writer.writerow(row)
                for index, bad in enumerate(({"queue_count": "-1"}, {"entry_rate_per_min": "nan"},
                    {"estimated_wait_min": "inf"}, {"received_at_utc": "bad"},
                    {"current_status": "PRIVATE"}, {"queue_trend": "unknown"}), 2):
                    writer.writerow({**row, "row_id": f"history:{index}", **bad})
            original = store.csv_path.read_bytes()
            result = self.make_store(root).history(minutes=0, now=now)
            self.assertEqual(len(result["records"]), 1)
            self.assertEqual(result["invalid_rows"], 6)
            self.assertEqual(store.csv_path.read_bytes(), original)

    def test_empty_history_and_invalid_ranges_do_not_invent_samples(self):
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            self.assertEqual(store.history()["records"], [])
            for minutes in (-1, True, 5, "15"):
                with self.assertRaises(ValueError): store.history(minutes=minutes)
            for limit in (0, 8001, True):
                with self.assertRaises(ValueError): store.history(limit=limit)

    def test_offline_dashboard_history_export_and_refresh_never_write(self):
        from dashboard.app import Dashboard
        now = datetime(2026, 10, 17, 12, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as root:
            store = self.make_store(root)
            self.append_sample(store, 1, now)
            reader = SerialLive(data_store=store, port_detector=lambda: None)
            reader.start = Mock()  # No hardware/network worker in this test.
            bridge = Mock()
            bridge.history.side_effect = AssertionError("Cloud forbidden")
            original = store.csv_path.read_bytes()
            with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE": "local", "SMART_QUEUE_DISABLE_ML": "1"}), patch("dashboard.app.utc_now", return_value=now):
                dash = Dashboard(bridge, local_reader=reader)
                for _ in range(3):
                    status, _, body = dash.response("/api/history?source=local&minutes=60&results=8000")
                    self.assertEqual(status, 200)
                    result = json.loads(body)
                    self.assertEqual(result["source"], "LOCAL CSV")
                    self.assertEqual(result["records"][0]["queue_count"], 2)
                    dash.response("/api/live")  # USB disconnected; history still available.
                self.assertEqual(dash.response("/download-local.csv")[0], 200)
                self.assertEqual(dash.response("/api/history?source=local&minutes=7")[0], 400)
                self.assertEqual(dash.response("/api/history?source=local&minutes=15&minutes=60")[0], 400)
                dash.close()
            bridge.history.assert_not_called()
            bridge.poll_telemetry.assert_not_called()
            self.assertEqual(store.csv_path.read_bytes(), original)

    def test_incompatible_existing_csv_is_preserved(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "hardware_telemetry.csv"
            path.write_text("old,header\nexisting,data\n")
            original = path.read_bytes()
            store = self.make_store(root)
            with self.assertRaises(ValueError): self.append_sample(store, 1, now)
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(store.status()["storage_status"], "ERROR")

    def test_failed_ledger_flush_remains_retryable_after_server_ack(self):
        with tempfile.TemporaryDirectory() as root:
            calls = []
            def ok(request, timeout):
                calls.append(json.loads(request.data)["rows"][0]["row_id"])
                return Reply(b'{"ok":true}')
            store = self.make_store(root, webhook="https://example.invalid/hook", opener=ok)
            self.append_sample(store, 1, datetime.now(timezone.utc))
            with patch("local_live.hardware_data.os.fsync", side_effect=OSError("disk")):
                with self.assertRaises(OSError): store.sync_once()
            self.assertEqual(store.status()["pending_sync"], 1)
            self.assertEqual(store.sync_once(), 1)
            self.assertEqual(calls, ["history:1", "history:1"])
            self.assertEqual(self.make_store(root).status()["pending_sync"], 0)


class TestQueueEvents(unittest.TestCase):
    def sample(self, sequence, entries, exits, session="session", **changes):
        return {"row_id": f"{session}:{sequence}", "session_id": session,
            "sample_sequence": sequence, "received_at_utc": "2026-10-17T12:30:00Z",
            "queue_count": entries - exits, "estimated_wait_min": 4.25,
            "current_status": "LOW", "queue_trend": "STABLE",
            "accepted_entries": entries, "accepted_exits": exits, **changes}

    def raw_csv(self, rows):
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
        return output.getvalue().encode()

    def events(self, rows):
        return list(csv.DictReader(io.StringIO(queue_events_csv(self.raw_csv(rows)).decode())))

    def test_entries_exits_exact_schema_and_local_observation_time(self):
        rows = [self.sample(1, 0, 0), self.sample(2, 1, 0), self.sample(3, 1, 1)]
        events = self.events(rows)
        self.assertEqual(list(events[0]), list(EVENT_COLUMNS))
        self.assertEqual([e['event_type'] for e in events], ['ENTRY', 'EXIT'])
        self.assertEqual([e['queue_count'] for e in events], ['1', '0'])
        self.assertEqual(events[0]['estimated_wait_min'], '4.25')
        self.assertEqual(events[0]['accepted_entries'], '1')
        self.assertEqual(events[1]['accepted_exits'], '1')
        stamp = datetime.fromisoformat(events[0]['local_time'])
        self.assertEqual(stamp, datetime(2026, 10, 17, 12, 30, tzinfo=timezone.utc))
        self.assertEqual(stamp.utcoffset(), stamp.astimezone().utcoffset())

    def test_first_reading_does_not_invent_historic_events(self):
        self.assertEqual(self.events([self.sample(1, 50, 20)]), [])
        result = queue_events_csv(self.raw_csv([])).decode()
        self.assertEqual(result.strip(), ','.join(EVENT_COLUMNS))

    def test_unchanged_readings_and_ignored_empty_exits_do_not_create_events(self):
        rows = [self.sample(1, 0, 0), self.sample(2, 0, 0, ignored_empty_exits=2),
                self.sample(3, 0, 0, estimated_wait_min=0, queue_trend='FALLING')]
        self.assertEqual(self.events(rows), [])

    def test_sessions_have_independent_baselines(self):
        rows = [self.sample(1, 5, 2, 'a'), self.sample(2, 6, 2, 'a'),
                self.sample(1, 50, 20, 'b'), self.sample(2, 50, 21, 'b')]
        self.assertEqual([e['event_type'] for e in self.events(rows)], ['ENTRY', 'EXIT'])

    def test_either_counter_reset_rebaselines_both(self):
        for entries, exits in ((0, 0), (12, 1), (6, 6)):
            with self.subTest(entries=entries, exits=exits):
                rows = [self.sample(1, 10, 5), self.sample(2, entries, exits),
                        self.sample(3, entries + 1, exits)]
                events = self.events(rows)
                self.assertEqual(len(events), 1)
                self.assertEqual(events[0]['event_type'], 'ENTRY')
                self.assertEqual(events[0]['accepted_entries'], str(entries + 1))

    def test_duplicates_repeats_and_out_of_order_samples_do_not_rewind_counters(self):
        rows = [self.sample(1, 0, 0), self.sample(3, 1, 0), self.sample(3, 1, 0),
                self.sample(2, 0, 0), self.sample(4, 1, 0), self.sample(5, 1, 1)]
        self.assertEqual([e['event_type'] for e in self.events(rows)], ['ENTRY', 'EXIT'])

    def test_batched_changes_use_only_observed_snapshot_values(self):
        rows = [self.sample(1, 4, 2), self.sample(2, 7, 4, queue_count=3)]
        events = self.events(rows)
        self.assertEqual([e['event_type'] for e in events], ['ENTRY', 'EXIT'])
        for event in events:
            self.assertEqual(event['queue_count'], '3')
            self.assertEqual(event['accepted_entries'], '7')
            self.assertEqual(event['accepted_exits'], '4')
        self.assertEqual(events[0]['local_time'], events[1]['local_time'])

    def test_malformed_rows_break_continuity_without_fabricated_events(self):
        for changes in ({'accepted_entries':'bad'}, {'accepted_exits':-1},
                        {'estimated_wait_min':'NaN'}, {'estimated_wait_min':'inf'},
                        {'queue_count':-1}, {'current_status':'BAD'},
                        {'received_at_utc':'2026-10-17T12:30:00'}, {'queue_trend':'BAD'}):
            with self.subTest(changes=changes):
                rows = [self.sample(1, 0, 0), self.sample(2, 1, 0, **changes),
                        self.sample(3, 2, 0), self.sample(4, 3, 0)]
                events = self.events(rows)
                self.assertEqual(len(events), 1)
                self.assertEqual(events[0]['accepted_entries'], '3')
        with self.assertRaises(ValueError): queue_events_csv(b'wrong,header\n')

    def test_offline_download_is_repeatable_and_preserves_raw_csv_and_ledger(self):
        from dashboard.app import Dashboard, make_handler
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'hardware_telemetry.csv'
            ledger = Path(root) / 'synced.log'
            original = self.raw_csv([self.sample(1, 0, 0), self.sample(2, 1, 0)])
            path.write_bytes(original)
            ledger.write_bytes(b'session:1\n')
            store = HardwareTelemetryStore(path, ledger_path=ledger, webhook='', sync_token='')
            reader = Mock()
            reader.local_csv_bytes.side_effect = store.export_bytes
            bridge = Mock()
            with patch.dict('os.environ', {'SMART_QUEUE_DATA_SOURCE':'local'}):
                dash = Dashboard(bridge, local_reader=reader)
            for _ in range(3):
                status, content_type, body = dash.response('/download-events.csv')
                self.assertEqual(status, 200)
                self.assertTrue(content_type.startswith('text/csv'))
                self.assertEqual(len(list(csv.DictReader(io.StringIO(body.decode())))), 1)
                self.assertEqual(body, queue_events_csv(original))
            handler = object.__new__(make_handler(dash))
            handler.path = '/download-events.csv'
            handler.wfile = io.BytesIO()
            handler.send_response = Mock(); handler.send_header = Mock(); handler.end_headers = Mock()
            with patch('dashboard.app.utc_now', return_value=datetime(2026, 10, 17, tzinfo=timezone.utc)):
                handler.do_GET()
            handler.send_header.assert_any_call('Content-Disposition', 'attachment; filename="smart_queue_events_2026-10-17.csv"')
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(ledger.read_bytes(), b'session:1\n')
            reopened = HardwareTelemetryStore(path, ledger_path=ledger, webhook='', sync_token='')
            self.assertEqual(queue_events_csv(reopened.export_bytes()), body)
            reader.start.assert_not_called()
            bridge.poll_telemetry.assert_not_called()
            bridge.history.assert_not_called()
            bridge.predict_telemetry.assert_not_called()

    def test_export_failure_is_sanitized(self):
        from dashboard.app import Dashboard
        reader = Mock()
        reader.local_csv_bytes.side_effect = OSError('private-token-or-webhook')
        with patch.dict('os.environ', {'SMART_QUEUE_DATA_SOURCE':'local'}):
            dash = Dashboard(Mock(), local_reader=reader)
        status, _, body = dash.response('/download-events.csv')
        self.assertEqual(status, 503)
        self.assertNotIn(b'private-token-or-webhook', body)
        self.assertIn(b'Queue events export unavailable', body)


class TestHardwareEvidence(unittest.TestCase):
    def rows(self, count):
        rows = []
        for sequence in range(1, count + 1):
            row = dict.fromkeys(CSV_COLUMNS, "")
            row.update(row_id=f"session:{sequence}", session_id="session", sample_sequence=str(sequence),
                received_at_utc=(datetime(2026, 10, 17, tzinfo=timezone.utc)+timedelta(seconds=sequence)).isoformat(),
                queue_count="2", entry_rate_per_min="1.0", exit_rate_per_min="0.5",
                net_growth_rate_per_min="0.5", rolling_avg_queue="2.0", estimated_wait_min="4.0",
                current_status="LOW", queue_trend="STABLE", accepted_entries=str(sequence+2), accepted_exits=str(sequence))
            rows.append(row)
        return rows

    def raw(self, rows):
        out = io.StringIO(newline="")
        writer = csv.DictWriter(out, fieldnames=CSV_COLUMNS)
        writer.writeheader(); writer.writerows(rows)
        return out.getvalue().encode()

    def test_latest_thousand_ordered_by_timestamp_not_lexical_id(self):
        rows = self.rows(1205)
        result = hardware_evidence(self.raw(list(reversed(rows))))
        self.assertEqual(result['total_samples'],1205)
        self.assertEqual(len(result['records']),1000)
        self.assertEqual(result['records'][0],rows[-1])
        self.assertEqual(result['records'][-1],rows[205])
        self.assertEqual([int(r['sample_sequence']) for r in result['records']],list(range(1205,205,-1)))

    def test_tied_timestamps_keep_distinct_samples_in_reverse_append_order(self):
        rows = self.rows(30)
        for row in rows: row['received_at_utc'] = rows[0]['received_at_utc']
        result = hardware_evidence(self.raw(rows))
        self.assertEqual([r['sample_sequence'] for r in result['records']],list(map(str,range(30,0,-1))))

    def test_duplicates_and_invalid_rows_are_neither_padded_nor_exported(self):
        rows = self.rows(6)
        rows[1]['accepted_entries']='-1'
        rows[2]['estimated_wait_min']='nan'
        rows[3]['received_at_utc']='invalid'
        rows[4]['entry_rate_per_min']='inf'
        result = hardware_evidence(self.raw(rows+[rows[-1]]))
        self.assertEqual(result['total_samples'],2)
        self.assertEqual(result['invalid_rows'],4)
        self.assertEqual([r['sample_sequence'] for r in result['records']],['6','1'])

    def test_offline_api_and_download_counts_match_and_preserve_raw(self):
        from dashboard.app import Dashboard, make_handler
        for count in (0, 1, 24, 25, 26, 999, 1000, 1001):
            with self.subTest(count=count), tempfile.TemporaryDirectory() as root:
                raw = self.raw(self.rows(count))
                path = Path(root)/'hardware_telemetry.csv';path.write_bytes(raw)
                store = HardwareTelemetryStore(path,webhook='',sync_token='')
                reader=Mock();reader.local_csv_bytes.side_effect=store.export_bytes
                bridge=Mock()
                with patch.dict('os.environ',{'SMART_QUEUE_DATA_SOURCE':'local'}):
                    dashboard=Dashboard(bridge,local_reader=reader)
                status,_,body=dashboard.response('/api/hardware-evidence')
                data=json.loads(body)
                self.assertEqual(status,200)
                self.assertEqual(data['total_samples'],count)
                self.assertEqual(len(data['records']),min(count,1000))
                status,mime,body=dashboard.response('/download-latest-readings.csv')
                self.assertEqual(status,200);self.assertTrue(mime.startswith('text/csv'))
                exported=csv.DictReader(io.StringIO(body.decode()))
                self.assertEqual(exported.fieldnames,list(CSV_COLUMNS))
                exported=list(exported)
                self.assertEqual(len(exported),min(count,1000))
                self.assertEqual([r['received_at_utc'] for r in exported],[r['received_at_utc'] for r in data['records']])
                self.assertEqual(path.read_bytes(),raw)
                reader.start.assert_not_called();bridge.poll_telemetry.assert_not_called();bridge.history.assert_not_called()
                handler=object.__new__(make_handler(dashboard));handler.path='/download-latest-readings.csv'
                handler.wfile=io.BytesIO();handler.send_header=Mock();handler.send_response=Mock();handler.end_headers=Mock()
                with patch('dashboard.app.utc_now',return_value=datetime(2026,10,17,tzinfo=timezone.utc)):handler.do_GET()
                handler.send_header.assert_any_call('Content-Disposition','attachment; filename="smart_queue_latest_1000_readings_2026-10-17.csv"')

    def test_unavailable_is_distinct_from_empty_and_never_exposes_error(self):
        from dashboard.app import Dashboard
        reader=Mock();reader.local_csv_bytes.side_effect=OSError('PRIVATE-WEBHOOK')
        with patch.dict('os.environ',{'SMART_QUEUE_DATA_SOURCE':'local'}):
            dashboard=Dashboard(Mock(),local_reader=reader)
        for path in ('/api/hardware-evidence','/download-latest-readings.csv'):
            status,_,body=dashboard.response(path)
            self.assertEqual(status,503);self.assertNotIn(b'PRIVATE-WEBHOOK',body)
        with self.assertRaises(ValueError): hardware_evidence(b'wrong,header\n')


if __name__ == "__main__":
    unittest.main()
