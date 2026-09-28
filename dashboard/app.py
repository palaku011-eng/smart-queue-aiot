"""Local Phase-2 control center; all cloud access stays behind the Python bridge."""

import csv
import io
import json
import os
import re
import time
from collections import OrderedDict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from typing import Any
from urllib.parse import parse_qs, urlsplit

from cloud.thingspeak_live import ThingSpeakLive, parse_timestamp, validate_results
from local_live.serial_live import FRESH_SECONDS, WAITING_MESSAGE, SerialLive

HOST = "127.0.0.1"
PORT = 8000
REFRESH_SECONDS = 20
CSV_COLUMNS = (
    "entry_id", "created_at", "queue_count", "entry_rate_per_min", "exit_rate_per_min",
    "net_growth_rate_per_min", "rolling_avg_queue", "estimated_wait_min", "current_status", "queue_trend",
)
LABELS = ("LOW", "MEDIUM", "HIGH")
TRENDS = ("RISING", "STABLE", "FALLING")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def positive_setting(name: str, default: str | None = None) -> int | None:
    """Validate configuration without ever echoing its value."""
    value = os.environ.get(name, default)
    if value is None:
        return None
    if not re.fullmatch(r"[0-9]{1,20}", value) or int(value) <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return int(value)


def collection_progress(entry_id: int | None, start_id: int | None, target: int = 1000) -> dict:
    """Count cloud entry IDs since the configured start, independently of queue size."""
    if type(target) is not int or target <= 0:
        raise ValueError("Collection target must be positive")
    if start_id is not None and (type(start_id) is not int or start_id <= 0):
        raise ValueError("Collection start must be positive")
    collected = max(0, entry_id - start_id + 1) if entry_id is not None and start_id is not None else None
    return {
        "start_id": start_id, "target": target, "collected": collected,
        "remaining": max(0, target - collected) if collected is not None else None,
        "progress_percent": min(100.0, collected / target * 100) if collected is not None else None,
        "complete": collected is not None and collected >= target,
    }


def freshness(created_at: str | None, fetch_ok: bool, now: datetime | None = None) -> tuple[str, float | None]:
    """Future/unknown timestamps cannot claim LIVE, even after a successful fetch."""
    age = None
    if created_at:
        try:
            elapsed = ((now or utc_now()) - parse_timestamp(created_at)).total_seconds()
            if elapsed >= 0:
                age = elapsed
        except ValueError:
            pass
    if not fetch_ok:
        return "OFFLINE", age
    return ("LIVE" if age is not None and age <= 60 else "STALE"), age


def summarize_history(records: list[dict]) -> dict:
    """Summarize only the actual loaded observations; empty metrics remain unknown."""
    count = len(records)
    def mean(field: str) -> float | None:
        return sum(row[field] for row in records) / count if count else None
    def distribution(field: str, labels: tuple) -> dict:
        counts = {label: sum(row[field] == label for row in records) for label in labels}
        return {label: {"count": number, "percent": number / count * 100 if count else 0.0}
                for label, number in counts.items()}
    return {
        "records_loaded": count,
        "minimum_queue": min((row["queue_count"] for row in records), default=None),
        "maximum_queue": max((row["queue_count"] for row in records), default=None),
        "average_queue": mean("queue_count"), "average_estimated_wait": mean("estimated_wait_min"),
        "maximum_estimated_wait": max((row["estimated_wait_min"] for row in records), default=None),
        "average_entry_rate": mean("entry_rate_per_min"), "average_exit_rate": mean("exit_rate_per_min"),
        "status_distribution": distribution("current_status", LABELS),
        "trend_distribution": distribution("queue_trend", TRENDS),
    }


def csv_bytes(records: list[dict]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=CSV_COLUMNS, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(records)
    return output.getvalue().encode("utf-8")


def json_response(status: int, payload: dict) -> tuple[int, str, bytes]:
    return status, "application/json; charset=utf-8", json.dumps(payload, allow_nan=False).encode("utf-8")


class Dashboard:
    """Cache real live/history requests separately; preserve the last successful live reading."""

    def __init__(self, bridge: ThingSpeakLive | None = None, *, local_reader=None) -> None:
        self.source_mode = os.environ.get("SMART_QUEUE_DATA_SOURCE", "auto").lower()
        if self.source_mode not in ("auto", "local", "cloud"):
            raise ValueError("SMART_QUEUE_DATA_SOURCE must be auto, local, or cloud")
        self._local = local_reader if local_reader is not None else SerialLive()
        self._cloud_available = self.source_mode == "cloud" or (
            self.source_mode == "auto" and bool(os.environ.get("THINGSPEAK_CHANNEL_ID")
                                               or os.environ.get("THINGSPEAK_READ_API_KEY")))
        self._bridge = bridge if bridge is not None else ThingSpeakLive()
        self.ml_disabled = os.environ.get("SMART_QUEUE_DISABLE_ML") == "1"
        try:
            self.channel_id = positive_setting("THINGSPEAK_CHANNEL_ID", "3506484") if self._cloud_available else None
            self.start_id = positive_setting("SMART_QUEUE_COLLECTION_START_ID") if self._cloud_available else None
            self.target = positive_setting("SMART_QUEUE_COLLECTION_TARGET_COUNT", "1000") if self._cloud_available else 1000
        except ValueError:
            if self.source_mode == "cloud":
                raise
            # Optional invalid cloud settings cannot disable local USB telemetry.
            self._cloud_available = False
            self.channel_id, self.start_id, self.target = None, None, 1000
        self._live_lock, self._history_lock = Lock(), Lock()
        self._next_fetch = 0.0
        self._result = None
        self._fetch_ok = False
        self._prediction = None
        self._history_cache = OrderedDict()

    def close(self) -> None:
        """Release the serial reader when the HTTP server stops."""
        self._local.close()

    def live(self) -> tuple[int, dict]:
        """Prefer fresh USB data; cloud fallback never gates local processing."""
        local = None
        if self.source_mode != "cloud":
            self._local.start()
            local = self._local.latest(predict=not self.ml_disabled)
            if local["ok"] or not self._cloud_available:
                return self._local_response(local)
        status, payload = self._cloud_live()
        if local is not None and not payload["ok"] and payload["telemetry"] is None:
            return self._local_response(local)
        payload.update({
            "data_source": "THINGSPEAK", "esp32_connected": False,
            # Cloud fields do not report the device's current Wi-Fi status.
            "wifi_connected": None, "cloud_synced": payload["ok"],
            "freshness_seconds": 60, "source_mode": self.source_mode,
        })
        if self.source_mode == "auto":
            payload["refresh_seconds"] = 2  # Re-check USB promptly; cloud remains cached for 20s.
        return status, payload

    def _local_response(self, result: dict) -> tuple[int, dict]:
        ok = result["ok"]
        prediction = result.get("prediction") if ok else None
        if prediction is not None:
            prediction = {
                "predicted_status": prediction["predicted_status"],
                "prediction_horizon_minutes": prediction["prediction_horizon_minutes"],
                "probabilities": {label: prediction["probabilities"][label] for label in LABELS}
                if prediction["probabilities"] is not None else None,
            }
        telemetry = result.get("telemetry")
        payload = {
            "ok": ok, "cloud_status": "LIVE" if ok else "OFFLINE",
            "data_source": "LOCAL USB", "source_mode": self.source_mode,
            "esp32_connected": ok,
            "wifi_connected": result.get("wifi_connected") if ok else None,
            "cloud_synced": result.get("cloud_synced") if ok else None,
            "thingspeak_status": "CONNECTED" if ok and result.get("wifi_connected")
                                 and result.get("cloud_synced") else "DISCONNECTED",
            "telemetry_age_seconds": result.get("age_seconds"), "freshness_seconds": FRESH_SECONDS,
            "created_at": result.get("created_at"), "entry_id": None, "channel_id": self.channel_id,
            "telemetry": {key: telemetry[key] for key in CSV_COLUMNS[2:]} if telemetry else None,
            "prediction": prediction, "ml_disabled": self.ml_disabled,
            "ai_status": "ACTIVE" if prediction is not None else "TEMPORARILY UNAVAILABLE",
            # USB protocol contains no cloud entry ID: never invent collection progress.
            "collection": collection_progress(None, self.start_id, self.target),
            "server_time": utc_now().isoformat(), "refresh_seconds": 2,
            "error": None if ok else WAITING_MESSAGE,
        }
        return (200 if ok else 503), payload

    def _cloud_live(self) -> tuple[int, dict]:
        with self._live_lock:
            if time.monotonic() >= self._next_fetch:
                self._prediction = None
                try:
                    entry = self._bridge.poll_telemetry()
                    # Whitelist the bridge schema instead of passing arbitrary fields through.
                    parse_timestamp(entry["created_at"])
                    result = {"entry_id": entry["entry_id"], "created_at": entry["created_at"],
                              "telemetry": {key: entry["telemetry"][key] for key in CSV_COLUMNS[2:]}}
                    self._result, self._fetch_ok = result, True
                except Exception:
                    self._fetch_ok = False
                if self._fetch_ok and not self.ml_disabled:
                    try:
                        prediction = self._bridge.predict_telemetry(self._result)
                        if prediction["predicted_status"] not in LABELS:
                            raise ValueError("Invalid prediction")
                        probabilities = prediction["probabilities"]
                        self._prediction = {
                            "predicted_status": prediction["predicted_status"],
                            "prediction_horizon_minutes": 10,
                            "probabilities": {label: float(probabilities[label]) for label in LABELS}
                            if probabilities is not None else None,
                        }
                    except Exception:
                        # A blocked model never takes working cloud telemetry offline.
                        self._prediction = None
                self._next_fetch = time.monotonic() + REFRESH_SECONDS
            result = self._result or {}
            state, age = freshness(result.get("created_at"), self._fetch_ok)
            payload = {
                "ok": self._fetch_ok, "cloud_status": state,
                "thingspeak_status": "CONNECTED" if self._fetch_ok else "DISCONNECTED",
                "telemetry_age_seconds": age, "channel_id": self.channel_id,
                "entry_id": result.get("entry_id"), "created_at": result.get("created_at"),
                "telemetry": result.get("telemetry"), "prediction": self._prediction,
                "ml_disabled": self.ml_disabled,
                "ai_status": "ACTIVE" if self._prediction is not None and self._fetch_ok else "TEMPORARILY UNAVAILABLE",
                "collection": collection_progress(result.get("entry_id"), self.start_id, self.target),
                "server_time": utc_now().isoformat(), "refresh_seconds": REFRESH_SECONDS,
                "error": None if self._fetch_ok else "Live cloud refresh failed. Retaining the last successful reading; retrying next cycle.",
            }
            return (200 if self._fetch_ok else 503), payload

    def history(self, count: int) -> tuple[int, dict]:
        if not self._cloud_available:
            return 503, {"ok": False, "error": "Cloud history is unavailable in local mode. USB telemetry remains independent."}
        with self._history_lock:
            cached = self._history_cache.get(count)
            if cached is not None and time.monotonic() < cached[0]:
                self._history_cache.move_to_end(count)
                return cached[1], cached[2]
            try:
                records = [{key: row[key] for key in CSV_COLUMNS} for row in self._bridge.history(count)]
                payload = {"ok": True, "requested": count, "loaded": len(records), "records": records,
                           "summary": summarize_history(records), "loaded_at": utc_now().isoformat()}
                status = 200
            except Exception:
                payload = {"ok": False, "error": "History unavailable. Check the connection and that the channel records contain all eight telemetry fields."}
                status = 503
            self._history_cache[count] = (time.monotonic() + REFRESH_SECONDS, status, payload)
            self._history_cache.move_to_end(count)
            while len(self._history_cache) > 6:
                self._history_cache.popitem(last=False)
            return status, payload

    def response(self, path: str) -> tuple[int, str, bytes]:
        try:
            url = urlsplit(path)
            if url.path == "/":
                return 200, "text/html; charset=utf-8", render_dashboard(self.ml_disabled).encode("utf-8")
            if url.path == "/health":
                return 200, "text/plain; charset=utf-8", b"OK\n"
            if url.path == "/api/live":
                return json_response(*self.live())
            if url.path in ("/api/history", "/download.csv"):
                query = parse_qs(url.query, keep_blank_values=True, max_num_fields=10)
                if set(query) - {"results"} or len(query.get("results", ["100"])) != 1:
                    raise ValueError("Invalid query")
                count = validate_results(query.get("results", ["100"])[0])
                status, payload = self.history(count)
                if url.path == "/download.csv" and status == 200:
                    return 200, "text/csv; charset=utf-8", csv_bytes(payload["records"])
                return json_response(status, payload)
            return 404, "text/plain; charset=utf-8", b"Not found\n"
        except ValueError:
            return json_response(400, {"ok": False, "error": "Invalid request. results must be an integer from 1 to 8000."})
        except Exception:
            return json_response(503, {"ok": False, "error": "Dashboard data temporarily unavailable. Please retry."})


def make_handler(dashboard: Dashboard) -> type[BaseHTTPRequestHandler]:
    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, content_type, body = dashboard.response(self.path)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 200 and content_type.startswith("text/csv"):
                filename = f"smart_queue_hardware_telemetry_{utc_now().date().isoformat()}.csv"
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, format: str, *args: Any) -> None:
            pass  # Never log raw request URLs or exception text.
    return DashboardHandler


def main() -> None:
    try:
        dashboard = Dashboard()
    except ValueError:
        print("Invalid dashboard configuration. Check data source, channel ID and collection settings.")
        return
    try:
        with ThreadingHTTPServer((HOST, PORT), make_handler(dashboard)) as server:
            print(f"Smart Queue AIoT Control Center: http://{HOST}:{PORT}")
            print("Press Ctrl+C to stop.")
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                print("\nDashboard stopped.")
    finally:
        dashboard.close()



STYLE = """
:root{color-scheme:dark;--bg:#0b1220;--panel:#121e30;--edge:#27364d;--text:#edf4ff;--muted:#a0b2ca;--green:#5de4b2;--amber:#ffc469;--red:#ff8496;--blue:#83b8ff}
*{box-sizing:border-box}
body{margin:0;background:radial-gradient(ellipse at 85% 0,#182d48 0,transparent 48%),var(--bg);color:var(--text);font:15px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1400px;margin:auto;padding:18px clamp(16px,3vw,40px) 24px}
header{display:flex;align-items:flex-start;justify-content:space-between;gap:20px;margin:0 0 16px}
.eyebrow{font-size:11px;font-weight:800;letter-spacing:.16em;color:var(--green);text-transform:uppercase}
h1{font-size:clamp(26px,3vw,36px);line-height:1.15;letter-spacing:-.035em;margin:6px 0}
h2{font-size:19px;letter-spacing:-.015em;margin:0}
h3{font-size:15px;margin:0 0 12px}
p{margin:8px 0}
.muted,small,dt{color:var(--muted)}
.tag{border:1px solid var(--edge);border-radius:24px;padding:8px 16px;white-space:nowrap;font-size:12px;color:var(--muted)}
.statusbar{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));border:1px solid var(--edge);border-radius:14px;background:#0f1c2d;overflow:hidden;margin-bottom:16px}
.status-item{padding:10px 14px;border-right:1px solid var(--edge);font-size:13px}
.status-item:last-child{border:0}
.status-item small{display:block;font-size:10px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:4px}
.toolbar,.section-head{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;margin-bottom:12px}
.connectivity{display:flex;gap:8px 24px;flex-wrap:wrap;font-size:11px;color:var(--muted)}
.connectivity strong{color:var(--text)}
.toolbar{margin:10px 0 12px;font-size:12px}
.actions{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
button,select,.button{font:inherit;color:var(--text);background:#1b2c43;border:1px solid #354862;border-radius:9px;padding:9px 14px;cursor:pointer;font-size:12px;font-weight:650;text-decoration:none;transition:background .15s}
button:hover,.button:hover{background:#29425f}
button:disabled{opacity:.5;cursor:wait}
button:focus-visible,select:focus-visible,a:focus-visible,canvas:focus-visible{outline:2px solid var(--green);outline-offset:4px}
.primary{background:var(--green);color:#092b23;border-color:var(--green)}
.primary:hover{background:#8befcc}
.grid{display:grid;gap:12px}
.kpis{grid-template-columns:repeat(4,minmax(0,1fr));margin-bottom:10px}
.panel,.card{background:linear-gradient(145deg,#15243a,#111d2e);border:1px solid var(--edge);border-radius:12px;min-width:0}
.card{padding:13px 16px}
.card .label{color:var(--muted);font-size:12px}
.value{font-size:36px;line-height:1.3;font-weight:730;letter-spacing:-.04em;margin:6px 0 1px;overflow-wrap:anywhere}
.secondary .value{font-size:25px;margin-top:8px}
.card small{font-size:11px}
.card.accent{border-top:2px solid var(--green)}
.badge{display:inline-flex;align-items:center;gap:7px;padding:5px 10px;border-radius:7px;font-size:12px;font-weight:800;letter-spacing:.035em}
.low,.live{color:var(--green);background:#143f36}
.medium,.stale{color:var(--amber);background:#403321}
.high,.offline{color:var(--red);background:#412a38}
.neutral{color:var(--muted);background:#223147}
.live:before{content:"";width:7px;height:7px;background:var(--green);border-radius:50%;box-shadow:0 0 0 4px #5de4b21a;animation:pulse 2s infinite}
.panel{padding:16px;margin-top:14px}
.collection{background:linear-gradient(115deg,#163e3c,#162a42 75%);border-color:#285954}
.collection-values{display:flex;align-items:baseline;gap:10px;margin:20px 0 12px}
.collection-values strong{font-size:36px;letter-spacing:-.04em}
progress{width:100%;height:12px;border:0;border-radius:10px;overflow:hidden;background:#071e25}
progress::-webkit-progress-bar{background:#071e25}
progress::-webkit-progress-value{background:linear-gradient(90deg,#3aca9c,#8cf1cd);border-radius:10px;transition:width .6s}
progress::-moz-progress-bar{background:var(--green)}
.progress-info,.metadata{display:flex;flex-wrap:wrap;gap:10px 28px;font-size:12px;color:var(--muted);margin-top:14px}
.two-cols{grid-template-columns:repeat(2,minmax(0,1fr))}
.ai-title{color:var(--blue)}
.forecast{display:flex;gap:20px;align-items:center;flex-wrap:wrap;margin:8px 0}
.probabilities{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}
.probabilities div{font-size:11px}
.probabilities strong{font-size:18px;margin-left:8px}
.note{padding:14px 18px;background:#162c43;border:1px solid #304763;border-radius:10px;margin:12px 0;color:#c1d4ee}
.error{border-color:#705338;background:#31281f;color:#ffdcac}
.success{color:var(--green);font-weight:750}

.chart-box{position:relative;height:245px;min-width:0}
canvas{display:block;width:100%;height:100%;touch-action:pan-y}
.legend{display:flex;gap:16px;color:var(--muted);font-size:11px;margin:6px 0}
.legend span:before{content:"";display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--series,var(--blue));margin-right:6px}
.tooltip{position:absolute;pointer-events:none;left:16px;top:6px;max-width:calc(100% - 32px);white-space:pre-line;background:#071322ed;border:1px solid #405577;border-radius:8px;padding:9px 12px;font-size:11px;z-index:2}
.stats{grid-template-columns:repeat(4,minmax(0,1fr));margin-top:18px}
.stat{background:#0d1929;border:1px solid var(--edge);border-radius:10px;padding:14px}
.stat span{display:block;color:var(--muted);font-size:11px}
.stat strong{font-size:22px}
.distributions{display:flex;flex-wrap:wrap;gap:18px;margin-top:20px;font-size:12px}
.table-wrap{overflow-x:auto;max-width:100%;border:1px solid var(--edge);border-radius:10px}
table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}
th{text-align:left;color:var(--muted);background:#0c1929;font-size:10px;text-transform:uppercase;letter-spacing:.045em}
td,th{padding:9px 12px;border-bottom:1px solid var(--edge)}
tbody tr:hover{background:#1d3048}
.evidence{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:18px;margin-top:20px}
.evidence dt{font-size:11px}
.evidence dd{margin:6px 0 0;font-weight:650}
.flow{display:flex;flex-wrap:wrap;align-items:center;gap:10px;margin-top:20px}
.flow span{background:#0c1929;border:1px solid var(--edge);border-radius:9px;padding:12px;font-size:12px}
.flow b{color:var(--muted);font-weight:400}
.flow small{display:block;font-size:10px;margin-top:4px}
.export{border-color:#355574}
.export .actions{gap:6px;margin:10px 0 6px}
details summary{cursor:pointer;font-size:12px;font-weight:750;letter-spacing:.08em}
details ul{padding-left:20px;color:var(--muted)}
footer{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;font-size:11px;color:var(--muted);padding:26px 0}
dl{margin:0}
.collection{margin-top:0;padding:12px 16px}
.collection-line{display:flex;align-items:center;flex-wrap:wrap;justify-content:space-between;gap:8px;font-size:13px;margin-bottom:5px}
.collection-line strong{color:var(--text)}
.metadata{margin-top:8px;font-size:11px;gap:6px 16px}
.chart-tabs{display:flex;gap:6px;flex-wrap:wrap;margin:12px 0 8px}
.chart-tabs button[aria-selected="true"]{background:#214a44;border-color:var(--green);color:var(--green)}
.history-workspace .section-head{margin-bottom:4px}
#history-state{font-size:12px;margin:4px 0}
.technical>section{box-shadow:none;background:none;border:0;border-top:1px solid var(--edge);border-radius:0;padding:14px 0;margin-top:14px}
.technical .stats{margin-top:10px}
.technical .flow,.technical .evidence{margin-top:10px}
.technical summary{color:var(--muted)}

[hidden]{display:none!important}
.changed{animation:updated .2s ease}
@keyframes updated{0%{opacity:.7}
100%{opacity:1}
}
@keyframes pulse{50%{box-shadow:0 0 0 7px #5de4b208}
}
@media(prefers-reduced-motion:reduce){*,*:before{animation:none!important;transition:none!important}
}
@media(max-width:1050px){.statusbar{grid-template-columns:repeat(3,1fr)}
.status-item:nth-child(3){border-right:0}
.status-item:nth-child(-n+3){border-bottom:1px solid var(--edge)}
.value{font-size:30px}
.stats{grid-template-columns:repeat(2,1fr)}
}
@media(max-width:740px){header{display:block}
.tag{display:inline-block;margin-top:12px}
.kpis{grid-template-columns:repeat(2,minmax(0,1fr))}
.two-cols{grid-template-columns:1fr}
.evidence{grid-template-columns:repeat(2,1fr)}
.panel{padding:14px}
.status-item{padding:12px}
.value{font-size:27px}
.card{padding:12px}
}
@media(max-width:400px){.statusbar{grid-template-columns:repeat(2,1fr)}
.status-item{border-bottom:1px solid var(--edge)}
.evidence{grid-template-columns:1fr}
.probabilities strong{font-size:18px}
}

"""

PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Smart Queue AIoT Control Center</title><style>__STYLE__</style></head>
<body><main>
<header><div><div class="eyebrow">SMART QUEUE · LIVE AIoT SYSTEM</div><h1>Smart Queue AIoT Control Center</h1>
<p class="muted">Real-time hardware telemetry and congestion intelligence</p></div></header>
<section class="statusbar" aria-label="Live system status">
<div class="status-item"><small>Telemetry</small><span id="cloud-state" class="badge neutral">CONNECTING</span></div>
<div class="status-item"><small>ThingSpeak</small><strong id="thingspeak-state">CHECKING</strong></div>
<div class="status-item"><small>Last update age</small><strong id="telemetry-age">Unknown</strong></div>
<div class="status-item"><small>Latest Entry ID</small><strong id="entry-id">—</strong></div><div class="status-item"><small>Collection progress</small><strong id="collection-summary">—</strong></div></section>
<div class="connectivity" aria-label="Connectivity">
<span>DATA SOURCE: <strong id="data-source">WAITING</strong></span><span>ESP32: <strong id="esp32-state">WAITING</strong></span>
<span>Wi-Fi: <strong id="wifi-state">UNKNOWN</strong></span><span>ThingSpeak Sync: <strong id="sync-state">UNKNOWN</strong></span></div>
<div class="toolbar"><span class="muted" id="countdown" aria-live="polite">Connecting to live telemetry…</span><div class="actions"><button id="refresh-live" class="primary">Refresh Now</button><button id="pause-live">Pause Live Updates</button></div></div>
<div id="live-error" class="note error" role="status" hidden></div>
<noscript><p class="note">Enable JavaScript to load live telemetry, history, and charts. No sample data is displayed.</p></noscript>
<section class="grid kpis" aria-label="Primary queue metrics">
<div class="card accent"><div class="label">Current Queue</div><div class="value" id="queue_count">—</div><small>people waiting</small></div>
<div class="card"><div class="label">Estimated Wait</div><div class="value" id="estimated_wait_min">—</div><small>minutes</small></div>
<div class="card"><div class="label">Current Status</div><div class="value"><span id="current_status" class="badge neutral">UNKNOWN</span></div><small>current congestion level</small></div>
<div class="card"><div class="label">Queue Trend</div><div class="value" style="font-size:22px" id="queue_trend">—</div><small>recent direction</small></div></section>
<section class="grid kpis secondary" aria-label="Queue rates">
<div class="card"><div class="label">Entry Rate</div><div class="value" id="entry_rate_per_min">—</div><small>people / min</small></div>
<div class="card"><div class="label">Exit Rate</div><div class="value" id="exit_rate_per_min">—</div><small>people / min</small></div>
<div class="card"><div class="label">Net Growth</div><div class="value" id="net_growth_rate_per_min">—</div><small>people / min</small></div>
<div class="card"><div class="label">Rolling Average Queue</div><div class="value" id="rolling_avg_queue">—</div><small>people</small></div></section>
<section class="panel collection" aria-label="Real hardware dataset">
<div class="collection-line"><span class="eyebrow">REAL HARDWARE DATASET</span><span><strong id="collected">—</strong> / <span id="target">—</span> readings</span><span><strong id="progress-percent">—</strong> complete</span><span><strong id="remaining">—</strong> remaining</span></div>
<small>Cloud entry IDs only; unavailable for USB readings.</small>
<progress id="collection-progress" value="0" max="100" aria-label="Hardware collection progress"></progress><p class="success" id="collection-complete" hidden></p></section>
<div class="metadata"><span>Channel: <span id="channel">—</span></span><span><span id="timestamp-label">Telemetry UTC:</span> <time id="cloud-utc">—</time></span><span>Local time: <time id="cloud-local">—</time></span><span id="updated-age">Awaiting telemetry</span></div>
<div class="grid two-cols"><section class="panel" aria-label="AI prediction">
<div id="ai-unavailable" __AI_HIDDEN__><div class="eyebrow ai-title">AI Congestion Forecast</div><p>Temporarily unavailable on this Windows PC</p><p class="muted">Live IoT telemetry remains active</p></div>
<div id="ai-waiting" __WAIT_HIDDEN__><div class="eyebrow ai-title">AI Congestion Forecast</div><p class="muted">Waiting for a forecast from the saved model.</p></div>
<div id="ai-active" hidden><div class="eyebrow ai-title">AI Congestion Prediction - Next 10 Minutes</div><div class="forecast">Predicted: <span id="predicted-status" class="badge neutral">—</span></div><div class="probabilities"><div>LOW<strong id="prob-low">—</strong></div><div>MEDIUM<strong id="prob-medium">—</strong></div><div>HIGH<strong id="prob-high">—</strong></div></div><small>Forecast is based on the telemetry timestamp shown above.</small></div></section>

<section class="panel export"><div class="eyebrow">REAL CLOUD DATA EXPORT</div><div class="actions"><a class="button" href="/download.csv?results=100">Download Latest 100 CSV</a><a class="button" href="/download.csv?results=500">Download Latest 500 CSV</a><a class="button" href="/download.csv?results=1000">Download Latest 1000 CSV</a></div><small>Exports real ThingSpeak hardware telemetry.</small></section></div>

<section class="panel history-workspace" aria-label="Cloud history"><div class="section-head"><div><h2>Cloud History</h2></div><div class="actions"><label for="history-size" class="muted">Range</label><select id="history-size"><option value="50">Last 50</option><option value="100" selected>Last 100</option><option value="250">Last 250</option><option value="500">Last 500</option><option value="1000">Last 1000</option></select><button id="refresh-history">Refresh History</button></div></div><p id="history-state" class="muted" role="status">History has not loaded yet.</p>
<div class="chart-tabs" role="tablist" aria-label="History charts">
<button id="queue-tab" role="tab" aria-controls="queue-panel" aria-selected="true">Queue</button>
<button id="wait-tab" role="tab" aria-controls="wait-panel" aria-selected="false" tabindex="-1">Wait Time</button>
<button id="rate-tab" role="tab" aria-controls="rate-panel" aria-selected="false" tabindex="-1">Entry vs Exit</button>
<button id="status-tab" role="tab" aria-controls="status-panel" aria-selected="false" tabindex="-1">Status Distribution</button></div>
<div id="queue-panel" role="tabpanel" aria-labelledby="queue-tab"><div class="legend"><span style="--series:var(--green)">LOW ≤ 3</span><span style="--series:var(--amber)">MEDIUM 4–8</span><span style="--series:var(--red)">HIGH ≥ 9</span></div><div class="chart-box"><canvas id="queue-chart" tabindex="0" aria-label="Queue count history chart"></canvas><div class="tooltip" hidden></div></div></div>
<div id="wait-panel" role="tabpanel" aria-labelledby="wait-tab" hidden><div class="legend"><span>Estimated wait · minutes</span></div><div class="chart-box"><canvas id="wait-chart" tabindex="0" aria-label="Estimated wait history chart"></canvas><div class="tooltip" hidden></div></div></div>
<div id="rate-panel" role="tabpanel" aria-labelledby="rate-tab" hidden><div class="legend"><span style="--series:var(--green)">Entry rate</span><span style="--series:var(--amber)">Exit rate</span></div><div class="chart-box"><canvas id="rate-chart" tabindex="0" aria-label="Entry and exit rates history chart"></canvas><div class="tooltip" hidden></div></div></div>
<div id="status-panel" role="tabpanel" aria-labelledby="status-tab" hidden><div class="legend"><span>Actual observations in the loaded history</span></div><div class="chart-box"><canvas id="status-chart" tabindex="0" aria-label="LOW MEDIUM HIGH observation counts"></canvas><div class="tooltip" hidden></div></div></div></section>
<section class="panel"><div class="section-head"><div><h2>Recent Cloud Records</h2></div><div class="actions"><label for="table-size" class="muted">Show</label><select id="table-size"><option>10</option><option>25</option><option>50</option></select></div></div><div class="table-wrap"><table><thead><tr><th>Entry ID</th><th>Local Time</th><th>Queue</th><th>Entry Rate</th><th>Exit Rate</th><th>Net Growth</th><th>Wait</th><th>Status</th><th>Trend</th></tr></thead><tbody id="recent-records"><tr><td colspan="9">No records loaded.</td></tr></tbody></table></div></section>
<details class="panel technical" id="technical-details"><summary>Technical Details</summary><p class="muted" id="collection-start">Collection start not configured</p>
<section class="panel"><h3>HOW THE SYSTEM IS THINKING</h3><p class="eyebrow" style="margin-top:18px">Current telemetry interpretation</p><ul id="interpretation"><li>Waiting for real telemetry.</li></ul><small>Rule-based descriptions of current conditions, not AI predictions.</small></section>
<section class="panel"><div class="eyebrow">SESSION ANALYTICS</div><h2>Facts from the loaded records</h2><div id="session-stats" class="grid stats"></div><div class="distributions"><div><h3>Status distribution</h3><div id="status-distribution">—</div></div><div><h3>Trend distribution</h3><div id="trend-distribution">—</div></div></div></section>
<section class="panel"><div class="eyebrow">PHASE-2 VERIFICATION</div><h2>Evidence, at a glance.</h2><dl class="evidence"><div><dt>Real ESP32 telemetry</dt><dd id="evidence-hardware">UNKNOWN</dd></div><div><dt>ThingSpeak cloud storage</dt><dd id="evidence-cloud">UNKNOWN</dd></div><div><dt>Latest ThingSpeak Entry ID</dt><dd id="evidence-entry">—</dd></div><div><dt>Hardware readings this collection</dt><dd id="evidence-readings">—</dd></div><div><dt>Dashboard live sync</dt><dd id="evidence-sync">UNKNOWN</dd></div><div><dt>AI prediction</dt><dd id="evidence-ai">__AI_STATE__</dd></div></dl><small>Activity indicators reflect the observed cloud response and telemetry freshness.</small></section>
<section class="panel"><div class="eyebrow">SYSTEM ARCHITECTURE</div><div class="flow"><span>IR Sensors</span><b>→</b><span>ESP32 Edge Processing</span><b>→</b><span>Wi-Fi</span><b>→</b><span>ThingSpeak Cloud<small id="arch-cloud">UNKNOWN</small></span><b>→</b><span>Analytics</span><b>→</b><span>AI Prediction<small id="arch-ai">__AI_STATE__</small></span><b>→</b><span>Dashboard</span></div></section>
<button id="download-loaded" disabled>Download Loaded History CSV</button></details>
<footer><span>SMART QUEUE / REAL HARDWARE · REAL CLOUD RECORDS</span><span>Last dashboard refresh: <time id="dashboard-refreshed">—</time></span></footer>
</main><script>__SCRIPT__</script></body></html>"""

SCRIPT = r"""
'use strict';
const $ = id => document.getElementById(id);
const labels = ['LOW','MEDIUM','HIGH'];
const trends = {RISING:'↑ RISING',STABLE:'↔ STABLE',FALLING:'↓ FALLING'};
const fields = ['entry_id','created_at','queue_count','entry_rate_per_min','exit_rate_per_min','net_growth_rate_per_min','rolling_avg_queue','estimated_wait_min','current_status','queue_trend'];
const REFRESH_MS = 20000;
let refreshMs=REFRESH_MS;
let paused=false, liveBusy=false, nextRefresh=performance.now()+refreshMs;
let lastLive=null, receivedAt=0, transportOK=false, historyRows=[], historySummary=null, historyRequest=0;
const fmt = (value,digits=2) => value === null || value === undefined ? '—' : Number(value).toFixed(digits);
const growth = value => Number(value) === 0 ? '0.00' : (Number(value)>0?'+':'')+fmt(value);
function text(id,value){const el=$(id);const next=String(value ?? '—');if(el.textContent!==next){el.textContent=next;}}
function badge(id,label){const el=$(id);el.textContent=label;el.className='badge '+(labels.includes(label)?label.toLowerCase():'neutral');}
function element(tag,value,css=''){const el=document.createElement(tag);el.textContent=value;el.className=css;return el;}
async function getJSON(url){const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),15000);try{const response=await fetch(url,{cache:'no-store',signal:controller.signal});return {response,data:await response.json()};}finally{clearTimeout(timer);}}
function updateFreshness(){
 const age=lastLive?.telemetry_age_seconds;
 const seconds=age===null||age===undefined?null:age+(performance.now()-receivedAt)/1000;
 const state=!transportOK?'OFFLINE':seconds!==null&&seconds<=(lastLive?.freshness_seconds??60)?'LIVE':'STALE';
 $('cloud-state').textContent=state;$('cloud-state').className='badge '+state.toLowerCase();
 text('thingspeak-state',transportOK?(lastLive?.thingspeak_status??'DISCONNECTED'):'DISCONNECTED');
 const local=lastLive?.data_source==='LOCAL USB';
 const fresh=state==='LIVE';
 text('data-source',lastLive?.data_source??'WAITING');
 text('esp32-state',fresh&&lastLive?.esp32_connected?'CONNECTED':'WAITING');
 text('wifi-state',!fresh||lastLive?.wifi_connected==null?'UNKNOWN':lastLive.wifi_connected?'ONLINE':'OFFLINE');
 text('sync-state',!fresh?'OFFLINE':local?(lastLive.wifi_connected&&lastLive.cloud_synced?'ONLINE':'OFFLINE'):(transportOK?'ONLINE':'OFFLINE'));
 text('telemetry-age',seconds===null?'Unknown':Math.floor(seconds)+' sec ago');
 text('updated-age',seconds===null?'Timestamp unavailable':'Updated '+Math.floor(seconds)+' seconds ago');
 text('evidence-hardware',state==='LIVE'?'ACTIVE':state==='STALE'?'STALE':'UNKNOWN');
 text('evidence-cloud',$('sync-state').textContent==='ONLINE'?'ACTIVE':'UNKNOWN');text('arch-cloud',$('sync-state').textContent);
 text('evidence-sync',paused?'PAUSED':state==='LIVE'?'ACTIVE':state);
}
function updateAI(data){
 const prediction=data?.prediction;
 $('ai-waiting').hidden=true;$('ai-active').hidden=!prediction;$('ai-unavailable').hidden=!!prediction;
 if(prediction){badge('predicted-status',prediction.predicted_status);for(const label of labels){text('prob-'+label.toLowerCase(),prediction.probabilities?fmt(prediction.probabilities[label]*100,1)+'%':'Unavailable');}}
 const state=prediction&&transportOK?'ACTIVE':'TEMPORARILY UNAVAILABLE';text('evidence-ai',state);text('arch-ai',state);
}
function updateLive(data){
 lastLive=data;receivedAt=performance.now();transportOK=data.ok===true;
 refreshMs=(data.refresh_seconds??20)*1000;
 text('timestamp-label',data.data_source==='LOCAL USB'?'USB received UTC:':'Cloud UTC:');
 text('channel',data.channel_id);text('entry-id',data.entry_id);text('evidence-entry',data.entry_id);
 const t=data.telemetry;
 if(!t){for(const field of ['queue_count','estimated_wait_min','entry_rate_per_min','exit_rate_per_min','rolling_avg_queue','net_growth_rate_per_min','queue_trend'])text(field,'—');badge('current_status','UNKNOWN');text('cloud-utc','—');text('cloud-local','—');}
 if(t){for(const field of ['queue_count','estimated_wait_min','entry_rate_per_min','exit_rate_per_min','rolling_avg_queue'])text(field,fmt(t[field],field==='queue_count'?0:field==='estimated_wait_min'?1:2));
 text('net_growth_rate_per_min',growth(t.net_growth_rate_per_min));badge('current_status',t.current_status);text('queue_trend',trends[t.queue_trend]);
 text('cloud-utc',new Date(data.created_at).toISOString());text('cloud-local',new Date(data.created_at).toLocaleString());
 const descriptions=['Queue is '+t.current_status,'Net growth is '+(t.net_growth_rate_per_min>0?'positive':t.net_growth_rate_per_min<0?'negative':'zero'),'Queue trend is '+t.queue_trend,t.entry_rate_per_min>t.exit_rate_per_min?'Entry rate exceeds exit rate':t.entry_rate_per_min<t.exit_rate_per_min?'Exit rate exceeds entry rate':'Entry and exit rates match'];
 $('interpretation').replaceChildren(...descriptions.map(s=>element('li',s)));}
 const c=data.collection;
 if(c){text('collection-summary',(c.collected??'—')+' / '+c.target);text('collection-start',c.start_id===null?'Collection start not configured':'From entry #'+c.start_id);text('collected',c.collected);text('target',c.target);text('remaining',c.remaining);text('progress-percent',c.progress_percent===null?'—':fmt(c.progress_percent,1)+'%');$('collection-progress').value=c.progress_percent??0;
 $('collection-complete').hidden=!c.complete;text('collection-complete','✓ '+c.target+'+ REAL HARDWARE READINGS COLLECTED');text('evidence-readings',c.collected);}
 updateAI(data);updateFreshness();text('dashboard-refreshed',new Date().toLocaleString());
 $('live-error').hidden=transportOK;$('live-error').textContent=data.error||'Live refresh unavailable. Last successful values remain visible.';
}
async function refreshLive(){
 if(liveBusy)return;liveBusy=true;$('refresh-live').disabled=true;
 try{const {response,data}=await getJSON('/api/live');if(data.cloud_status){updateLive(data);}else{throw Error('Unavailable');}if(!response.ok)transportOK=false;}
 catch{transportOK=false;updateFreshness();updateAI(null);$('live-error').hidden=false;$('live-error').textContent='Live refresh failed. Last successful values remain visible; retrying next cycle.';}
 finally{liveBusy=false;$('refresh-live').disabled=false;nextRefresh=performance.now()+refreshMs;tick();}
}
function tick(){if(lastLive||!liveBusy)updateFreshness();const left=Math.max(0,Math.ceil((nextRefresh-performance.now())/1000));text('countdown',paused?'Live updates paused':liveBusy?'Refreshing live telemetry…':'Next refresh in '+left+'s');if(!paused&&!liveBusy&&left===0)refreshLive();}
$('refresh-live').addEventListener('click',refreshLive);
$('pause-live').addEventListener('click',()=>{paused=!paused;$('pause-live').textContent=paused?'Resume Live Updates':'Pause Live Updates';nextRefresh=performance.now()+refreshMs;tick();});
function renderStats(){
 const metrics=[['Records loaded','records_loaded',0],['Minimum queue','minimum_queue',0],['Maximum queue','maximum_queue',0],['Average queue','average_queue',2],['Average estimated wait','average_estimated_wait',2],['Maximum estimated wait','maximum_estimated_wait',2],['Average entry rate','average_entry_rate',2],['Average exit rate','average_exit_rate',2]];
 $('session-stats').replaceChildren(...metrics.map(([label,key,digits])=>{const node=element('div','','stat');node.append(element('span',label),element('strong',fmt(historySummary?.[key],digits)));return node;}));
 for(const [id,key,names] of [['status-distribution','status_distribution',labels],['trend-distribution','trend_distribution',Object.keys(trends)]]){
 $(id).replaceChildren(...names.map(label=>{const val=historySummary?.[key]?.[label];return element('p',label+': '+(val?val.count+' / '+fmt(val.percent,1)+'%':'—'));}));}
}
function renderTable(){
 const rows=[...historyRows].sort((a,b)=>new Date(b.created_at)-new Date(a.created_at)||b.entry_id-a.entry_id).slice(0,Number($('table-size').value));
 if(!rows.length){const tr=element('tr','');const td=element('td','No real records loaded.');td.colSpan=9;tr.append(td);$('recent-records').replaceChildren(tr);return;}
 $('recent-records').replaceChildren(...rows.map(row=>{const tr=element('tr','');for(const value of [row.entry_id,new Date(row.created_at).toLocaleString(),row.queue_count,fmt(row.entry_rate_per_min),fmt(row.exit_rate_per_min),growth(row.net_growth_rate_per_min),fmt(row.estimated_wait_min)])tr.append(element('td',value));
 for(const [value,css] of [[row.current_status,row.current_status.toLowerCase()],[trends[row.queue_trend],'neutral']]){const td=element('td','');td.append(element('span',value,'badge '+css));tr.append(td);}return tr;}));
}
async function loadHistory(){
 const request=++historyRequest, count=$('history-size').value;
 $('refresh-history').disabled=true;text('history-state','Loading real cloud records…');
 try{const {response,data}=await getJSON('/api/history?results='+encodeURIComponent(count));if(request!==historyRequest)return;if(!response.ok||!data.ok)throw Error('History unavailable');
 historyRows=data.records;historySummary=data.summary;renderStats();renderTable();drawAll();$('download-loaded').disabled=!historyRows.length;
 text('history-state',data.loaded+' actual records loaded (requested '+data.requested+'). Loaded '+new Date(data.loaded_at).toLocaleString()+'.'+(!data.loaded?' No history is available.':''));}
 catch{if(request===historyRequest)text('history-state','History unavailable or incomplete. '+(historyRows.length?'Showing the previous '+historyRows.length+' loaded records.':'No records displayed.')+' Use Refresh History to retry.');}
 finally{if(request===historyRequest)$('refresh-history').disabled=false;}
}
$('history-size').addEventListener('change',loadHistory);$('refresh-history').addEventListener('click',loadHistory);$('table-size').addEventListener('change',renderTable);
$('download-loaded').addEventListener('click',()=>{const cell=value=>'"'+String(value).replaceAll('"','""')+'"';const csv=[fields.join(','),...historyRows.map(row=>fields.map(key=>cell(row[key])).join(','))].join('\r\n')+'\r\n';const url=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8'}));const link=document.createElement('a');link.href=url;link.download='smart_queue_loaded_hardware_telemetry_'+new Date().toISOString().slice(0,10)+'.csv';link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);});

const chartSpecs={
 'queue-chart':{fields:['queue_count'],names:['Queue'],colors:['#5de4b2'],unit:'People'},
 'wait-chart':{fields:['estimated_wait_min'],names:['Wait'],colors:['#83b8ff'],unit:'Minutes'},
 'rate-chart':{fields:['entry_rate_per_min','exit_rate_per_min'],names:['Entry','Exit'],colors:['#5de4b2','#ffc469'],unit:'People / min'},
 'status-chart':{fields:[],names:labels,colors:['#5de4b2','#ffc469','#ff8496'],unit:'Records'}
};
function drawChart(id){
 const canvas=$(id),box=canvas.getBoundingClientRect(),dpr=window.devicePixelRatio||1,w=Math.max(200,box.width),h=245;
 canvas.width=w*dpr;canvas.height=h*dpr;const ctx=canvas.getContext('2d');ctx.scale(dpr,dpr);ctx.clearRect(0,0,w,h);ctx.font='11px system-ui';ctx.fillStyle='#a0b2ca';
 if(!historyRows.length){ctx.textAlign='center';ctx.fillText('No real history loaded',w/2,h/2);canvas.chart=null;return;}
 const spec=chartSpecs[id],left=48,right=w-16,top=26,bottom=h-43,pw=right-left,ph=bottom-top;
 const counts=labels.map(label=>historyRows.filter(row=>row.current_status===label).length);
 let max=id==='status-chart'?Math.max(...counts,1):1;
 if(id!=='status-chart')for(const row of historyRows)for(const key of spec.fields)max=Math.max(max,row[key]);
 max=Math.ceil(max*1.12*10)/10;
 const y=value=>bottom-(value/max)*ph;
 if(id==='queue-chart'){for(const [lo,hi,color] of [[0,3,'#5de4b210'],[3,8,'#ffc46910'],[8,max,'#ff84960e']]){if(lo>=max)continue;ctx.fillStyle=color;ctx.fillRect(left,y(Math.min(hi,max)),pw,y(lo)-y(Math.min(hi,max)));}}
 ctx.textAlign='right';for(let i=0;i<=4;i++){const value=max*i/4,yy=y(value);ctx.strokeStyle='#2b3b51';ctx.beginPath();ctx.moveTo(left,yy);ctx.lineTo(right,yy);ctx.stroke();ctx.fillStyle='#a0b2ca';ctx.fillText(value>=10?value.toFixed(0):value.toFixed(1),left-8,yy+4);}
 ctx.textAlign='left';ctx.fillText(spec.unit,left,13);
 if(id==='status-chart'){
 const slot=pw/3;counts.forEach((value,index)=>{const x=left+slot*index+slot*.2;ctx.fillStyle=spec.colors[index];ctx.fillRect(x,y(value),slot*.6,bottom-y(value));ctx.textAlign='center';ctx.fillText(labels[index],x+slot*.3,bottom+20);ctx.fillText(String(value),x+slot*.3,y(value)-6);});canvas.chart={left,right,counts};return;}
 const times=historyRows.map(row=>new Date(row.created_at).getTime()),first=times[0],last=times[times.length-1],span=Math.max(1,last-first);
 const x=index=>times.length===1?left+pw/2:left+(times[index]-first)/span*pw;
 spec.fields.forEach((key,series)=>{ctx.strokeStyle=spec.colors[series];ctx.lineWidth=2;ctx.beginPath();historyRows.forEach((row,index)=>{if(index===0)ctx.moveTo(x(index),y(row[key]));else ctx.lineTo(x(index),y(row[key]));});ctx.stroke();if(historyRows.length===1){ctx.fillStyle=spec.colors[series];ctx.beginPath();ctx.arc(x(0),y(historyRows[0][key]),3,0,Math.PI*2);ctx.fill();}});
 const ticks=[...new Set([0,Math.floor((historyRows.length-1)/2),historyRows.length-1])];ctx.fillStyle='#a0b2ca';ticks.forEach((index,j)=>{ctx.textAlign=j===0?'left':j===ticks.length-1?'right':'center';ctx.fillText(new Date(times[index]).toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),x(index),bottom+20);});ctx.textAlign='center';ctx.fillText('Time · local',left+pw/2,h-4);
 canvas.chart={left,right,x};
}
let activeChart='queue-chart';
function drawAll(){drawChart(activeChart);}
function selectChart(id){
 activeChart=id;
 for(const chart of Object.keys(chartSpecs)){
  const name=chart.replace('-chart',''),selected=chart===id;
  $(name+'-panel').hidden=!selected;$(name+'-tab').setAttribute('aria-selected',String(selected));
  $(name+'-tab').tabIndex=selected?0:-1;$(chart).nextElementSibling.hidden=true;
 }
 drawAll();
}
for(const [index,id] of Object.keys(chartSpecs).entries()){
 const tab=$(id.replace('-chart','-tab'));
 tab.addEventListener('click',()=>selectChart(id));
 tab.addEventListener('keydown',event=>{
  const ids=Object.keys(chartSpecs);
  let next;
  if(event.key==='ArrowRight')next=(index+1)%ids.length;
  else if(event.key==='ArrowLeft')next=(index+ids.length-1)%ids.length;
  else if(event.key==='Home')next=0;
  else if(event.key==='End')next=ids.length-1;
  else return;
  event.preventDefault();selectChart(ids[next]);$(ids[next].replace('-chart','-tab')).focus();
 });
}
function showTooltip(id,event){const canvas=$(id),chart=canvas.chart,tip=canvas.nextElementSibling;if(!chart)return;const px=event.clientX-canvas.getBoundingClientRect().left;const spec=chartSpecs[id];
 if(id==='status-chart'){const index=Math.max(0,Math.min(2,Math.floor((px-chart.left)/(chart.right-chart.left)*3)));tip.textContent=labels[index]+': '+chart.counts[index]+' records / '+fmt(chart.counts[index]/historyRows.length*100,1)+'%';}
 else{let nearest=0;for(let i=1;i<historyRows.length;i++)if(Math.abs(chart.x(i)-px)<Math.abs(chart.x(nearest)-px))nearest=i;const row=historyRows[nearest];tip.textContent='#'+row.entry_id+' · '+new Date(row.created_at).toLocaleString()+'\n'+spec.fields.map((key,i)=>spec.names[i]+': '+fmt(row[key])).join('  |  ');}
 tip.hidden=false;
}
for(const id of Object.keys(chartSpecs)){const canvas=$(id);canvas.addEventListener('pointermove',event=>showTooltip(id,event));canvas.addEventListener('click',event=>showTooltip(id,event));canvas.addEventListener('pointerleave',()=>canvas.nextElementSibling.hidden=true);canvas.addEventListener('blur',()=>canvas.nextElementSibling.hidden=true);}
let resizeTimer;window.addEventListener('resize',()=>{clearTimeout(resizeTimer);resizeTimer=setTimeout(drawAll,120);});
renderStats();drawAll();refreshLive();loadHistory();setInterval(tick,1000);
"""


def render_dashboard(ml_disabled: bool = False) -> str:
    """Render a self-contained shell; data only arrives through local JSON endpoints."""
    return (PAGE.replace("__STYLE__", STYLE).replace("__SCRIPT__", SCRIPT)
            .replace("__AI_HIDDEN__", "" if ml_disabled else "hidden")
            .replace("__WAIT_HIDDEN__", "hidden" if ml_disabled else "")
            .replace("__AI_STATE__", "TEMPORARILY UNAVAILABLE" if ml_disabled else "UNKNOWN"))


if __name__ == "__main__":
    main()
