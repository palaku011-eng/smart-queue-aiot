"""Regression coverage for admin vs audience dashboard presentation."""
import json
import shutil
import subprocess
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from dashboard.app import Dashboard, render_audience, render_dashboard


NOW = datetime(2026, 10, 17, 0, 0, tzinfo=timezone.utc)


def live_cloud_record(timestamp=None):
    return {
        "entry_id": 123,
        "created_at": timestamp or (NOW - timedelta(seconds=5)).isoformat(),
        "telemetry": {
            "queue_count": 10, "estimated_wait_min": 20.0, "current_status": "HIGH",
            "queue_trend": "RISING", "entry_rate_per_min": 2.0,
            "exit_rate_per_min": 1.0, "net_growth_rate_per_min": 1.0,
            "rolling_avg_queue": 9.0,
        },
    }


class ViewTests(unittest.TestCase):
    def make_dashboard(self, source="cloud", record=None):
        bridge = Mock()
        bridge.poll_telemetry.return_value = record or live_cloud_record()
        bridge.predict_telemetry.return_value = {
            "predicted_status": "HIGH", "prediction_horizon_minutes": 10,
            "probabilities": {"LOW": 0.01, "MEDIUM": 0.10, "HIGH": 0.89},
        }
        reader = Mock()
        reader.dataset_status.return_value = {
            "target": 1000, "collected": 5000, "remaining": 0,
            "progress_percent": 100.0, "complete": True, "storage_status": "OK",
            "google_sheets_status": "PENDING", "synced_count": 3000, "pending_sync": 2000,
        }
        with patch.dict("os.environ", {"SMART_QUEUE_DATA_SOURCE": source,
                                     "SMART_QUEUE_COLLECTION_TARGET_COUNT": "1000"}):
            dash = Dashboard(bridge, local_reader=reader)
        return dash, bridge, reader

    def test_admin_and_audience_routes_read_only_render(self):
        dash, bridge, reader = self.make_dashboard()
        root = dash.response("/")
        admin = dash.response("/admin")
        audience = dash.response("/audience")
        self.assertEqual(root, admin)
        self.assertEqual(root[0], 200)
        self.assertEqual(audience[0], 200)
        self.assertIn(b'Admin dashboard', admin[2])
        self.assertIn(b'href="/audience"', admin[2])
        self.assertIn(b'href="/admin"', audience[2])
        self.assertIn(b'Estimated wait for a new arrival', audience[2])
        self.assertNotIn(b'Google Sheets', audience[2])
        self.assertNotIn(b'CSV', audience[2])
        self.assertNotIn(b'api_key', audience[2])
        bridge.poll_telemetry.assert_not_called()
        reader.start.assert_not_called()

    def test_admin_has_storage_safety_and_rule_label(self):
        html = render_dashboard()
        self.assertIn('id="synced-count"', html)
        self.assertIn('id="storage-note"', html)
        self.assertIn('STAFF ACTION · RULE-BASED', html)
        self.assertIn('DEVICE DIAGNOSTICS', html)
        self.assertIn('ESP32 ThingSpeak upload', html)
        self.assertIn('ThingSpeak data read', html)
        self.assertNotIn('innerHTML', html)

    def test_model_estimates_and_unavailable_training_ranges_are_disclosed(self):
        html = render_dashboard()
        self.assertIn("not verified real-world accuracy", html)
        self.assertIn("Training feature ranges are unavailable", html)
        self.assertIn("out-of-range reliability is not assessed", html)
        self.assertIn("not a guarantee", render_audience())

    def test_future_low_is_valid_when_fresh_current_status_is_high(self):
        with patch.dict("os.environ", {"SMART_QUEUE_DISABLE_ML":"0"}):
            dash, bridge, _ = self.make_dashboard()
        bridge.predict_telemetry.return_value = {"predicted_status":"LOW",
            "prediction_horizon_minutes":10, "probabilities":{"LOW":0.8,"MEDIUM":0.1,"HIGH":0.1}}
        with patch('dashboard.app.utc_now', return_value=NOW):
            _, result = dash.live()
        self.assertEqual(result['telemetry']['current_status'],'HIGH')
        self.assertEqual(result['prediction']['predicted_status'],'LOW')
        self.assertEqual(result['ai_status'],'ACTIVE')

    def test_bad_predictions_never_take_valid_usb_telemetry_offline(self):
        dash, _, reader = self.make_dashboard(source="local")
        for prediction in ({"predicted_status":"ERROR"},
                {"predicted_status":"HIGH","prediction_horizon_minutes":5},
                {"predicted_status":"HIGH","prediction_horizon_minutes":10,"probabilities":{"LOW":float('nan'),"MEDIUM":0,"HIGH":1}},
                {"predicted_status":"HIGH","prediction_horizon_minutes":10,"probabilities":{"LOW":0.1,"MEDIUM":0.1,"HIGH":0.1}},
                {"predicted_status":"HIGH","prediction_horizon_minutes":10,"probabilities":{"LOW":True,"MEDIUM":0,"HIGH":0}}):
            reader.latest.return_value = {**live_cloud_record(), "ok":True,"age_seconds":0.1,"prediction":prediction}
            status, result = dash.live()
            self.assertEqual(status,200)
            self.assertIsNone(result['prediction'])
            self.assertNotEqual(result['ai_status'],'ACTIVE')
            self.assertEqual(result['telemetry']['queue_count'],10)

    def test_stale_cloud_never_returns_active_ai_forecast(self):
        record = live_cloud_record((NOW - timedelta(hours=1)).isoformat())
        dash, bridge, _ = self.make_dashboard(record=record)
        with patch('dashboard.app.utc_now', return_value=NOW):
            status, payload = dash.live()
        self.assertEqual(status, 200)
        self.assertEqual(payload['cloud_status'], 'STALE')
        self.assertIsNone(payload['prediction'])
        self.assertNotEqual(payload['ai_status'], 'ACTIVE')
        bridge.predict_telemetry.assert_not_called()

    def test_local_diagnostics_visible_without_changing_model_features(self):
        dash, _, reader = self.make_dashboard(source="local")
        result = live_cloud_record()
        reader.latest.return_value = {
            "ok": True, "telemetry": result['telemetry'],
            "prediction": None, "created_at": result['created_at'],
            "wifi_connected": True, "cloud_synced": True,
            "age_seconds": 0.1, "diagnostics": {
                "entry_sensor": 0, "exit_sensor": 1, "accepted_entries": 12,
                "accepted_exits": 2, "ignored_empty_exits": 0,
                "wait_source": 0, "service_time_min": 2.0,
                "wifi_reason": 0, "wifi_stage": 6,
                "sync_token": "PRIVATE-NEVER-EXPOSE",
            },
        }
        status, payload = dash.live()
        self.assertEqual(status, 200)
        self.assertEqual(payload['diagnostics']['accepted_entries'], 12)
        self.assertNotIn('sync_token', json.dumps(payload))
        self.assertEqual(len(payload['telemetry']), 8)
        self.assertEqual(payload['collection']['synced_count'], 3000)
        reader.start.assert_called_once()

    def test_audience_has_stale_guard_and_no_external_dependencies(self):
        html = render_audience()
        self.assertIn("fetch('/api/live'", html)
        self.assertIn('clearLive(\'Queue readings are stale\')', html)
        self.assertIn("d.cloud_status!=='LIVE'", html)
        self.assertNotIn('<script src=', html)
        self.assertNotIn('https://', html)


    def test_primary_view_has_only_four_live_metrics_and_no_collection_target(self):
        html = render_dashboard()
        primary, technical = html.split('<details class="panel technical"', 1)
        self.assertEqual(primary.count('class="card'), 4)
        self.assertNotIn('Collection progress', html)
        self.assertNotIn('<progress', html)
        self.assertNotIn('id="target"', html)
        self.assertIn('DATASET EVIDENCE', technical)
        self.assertIn('Real Hardware Data Evidence', technical)
        self.assertNotIn('Real Hardware Data Evidence', primary)
        self.assertIn('Download Latest 1000 Readings CSV', technical)
        self.assertIn('href="/download-events.csv">Download Queue Events CSV', primary)
        self.assertNotIn('href="/download-local.csv"', primary)
        self.assertIn('href="/download-local.csv">Download Raw Hardware CSV', technical)
        for name in ('queue-chart', 'wait-chart', 'rate-chart', 'status-chart', 'history-range'):
            self.assertIn(f'id="{name}"', primary)
        self.assertIn('Last 15 minutes', primary)
        self.assertIn('All recorded time', primary)

    def test_local_forecast_requires_known_fresh_age_even_if_reader_claims_ok(self):
        dash, _, reader = self.make_dashboard(source="local")
        for age in (None, 6.0, -1.0, float("nan")):
            with self.subTest(age=age):
                reader.latest.return_value = {**live_cloud_record(), "ok": True,
                    "age_seconds": age, "prediction": {"predicted_status": "HIGH"}}
                status, result = dash.live()
                self.assertEqual(status, 503)
                self.assertIsNone(result['prediction'])
                self.assertEqual(result['ai_status'], 'TEMPORARILY UNAVAILABLE')

    def test_missing_storage_has_unknown_count_instead_of_invented_zero(self):
        dash, _, reader = self.make_dashboard()
        reader.dataset_status.side_effect = OSError('private-webhook-value')
        result = dash._dataset_status()
        self.assertIsNone(result['collected'])
        self.assertIsNone(result['pending_sync'])
        self.assertNotIn('private-webhook-value', json.dumps(result))

    @unittest.skipUnless(shutil.which('node'), 'Node required for audience runtime test')
    def test_audience_updates_offline_and_expires_forecast_without_network(self):
        script = render_audience().split('<script>', 1)[1].split('</script>', 1)[0]
        harness = r"""
const vm=require('node:vm'),assert=require('node:assert/strict'),fs=require('node:fs');
const script=JSON.parse(fs.readFileSync(0,'utf8'));let clock=0;
const nodes=new Map();const c={performance:{now:()=>clock},Number,String,
 document:{getElementById:id=>{if(!nodes.has(id))nodes.set(id,{});return nodes.get(id);}},
 AbortController,setTimeout:()=>1,clearTimeout(){},setInterval(){},fetch:()=>new Promise(()=>{})};
vm.createContext(c);vm.runInContext(script,c);
const data={ok:true,cloud_status:'LIVE',data_source:'LOCAL USB',wifi_connected:false,
 cloud_synced:false,telemetry_age_seconds:0,freshness_seconds:5,refresh_seconds:2,
 telemetry:{queue_count:7,estimated_wait_min:11.7,current_status:'MEDIUM',queue_trend:'RISING'},
 prediction:{predicted_status:'HIGH'}};
c.show(data);assert.equal(nodes.get('q').textContent,'7');assert.equal(nodes.get('wait').textContent,'11.7');
assert.equal(nodes.get('level').textContent,'MEDIUM');assert.equal(nodes.get('forecast').textContent,'HIGH congestion expected');
assert.equal(nodes.get('source').textContent,'Local sensor feed');
data.telemetry.queue_count=8;c.show(data);assert.equal(nodes.get('q').textContent,'8');
clock=6000;c.tick();assert.equal(nodes.get('forecast').textContent,'Not available');
assert.equal(nodes.get('level').textContent,'UNKNOWN');
data.telemetry_age_seconds=null;c.show(data);assert.equal(nodes.get('forecast').textContent,'Not available');
"""
        result = subprocess.run(['node', '-e', harness], input=json.dumps(script),
            capture_output=True, encoding='utf-8', timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
