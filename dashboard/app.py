"""Serve a local dashboard using the existing ThingSpeak prediction bridge."""

from datetime import datetime
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
import time
from typing import Any
from urllib.parse import urlsplit

from cloud.thingspeak_live import ThingSpeakLive


HOST = "127.0.0.1"
PORT = 8000
REFRESH_SECONDS = 20
STATUS_CLASSES = {"LOW": "low", "MEDIUM": "medium", "HIGH": "high"}
TREND_TEXT = {"RISING": "↑ RISING", "STABLE": "↔ STABLE", "FALLING": "↓ FALLING"}
STYLE = """
* { box-sizing: border-box; }
body { margin: 0; background: #f2f5f9; color: #192b40;
       font-family: system-ui, sans-serif; line-height: 1.5; }
main { max-width: 1160px; margin: auto; padding: 40px 24px; }
header { margin-bottom: 28px; }
.eyebrow { color: #385d7d; text-transform: uppercase; letter-spacing: .14em;
           font-size: .75rem; font-weight: 700; }
h1 { font-size: clamp(1.7rem, 4vw, 2.6rem); margin: 6px 0; }
h2 { font-size: 1.3rem; margin: 0 0 20px; }
.muted, dt { color: #526579; }
.grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 16px; }
.card, .prediction, .error { background: white; border: 1px solid #dce4ed;
                           border-radius: 16px; padding: 24px; }
.card dt { font-size: .9rem; }
dd { margin: 10px 0 0; }
.value { font-size: 1.7rem; font-weight: 700; overflow-wrap: anywhere; }
.hero .value { font-size: 2.4rem; }
.unit { display: block; font-size: .8rem; font-weight: 400; color: #526579; }
.badge { display: inline-block; border-radius: 8px; padding: 5px 12px;
         font-size: 1rem; font-weight: 750; }
.low { color: #14633b; background: #e4f5eb; }
.medium { color: #8c4c00; background: #fff1ce; }
.high { color: #a12331; background: #ffe7eb; }
.prediction { margin-top: 24px; border-top: 4px solid #355de5; }
.prediction-layout { display: grid; grid-template-columns: 1fr 2fr; gap: 24px; }
.probabilities { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.probability { padding: 16px; border-radius: 10px; }
.probability strong { display: block; font-size: 1.7rem; }
.metadata { display: flex; flex-wrap: wrap; gap: 12px 28px; font-size: .85rem;
            margin-top: 24px; color: #526579; overflow-wrap: anywhere; }
.error { border-left: 5px solid #ba6815; }
dl { margin: 0; }
footer { margin-top: 28px; color: #526579; font-size: .8rem; }
@media (max-width: 850px) { .grid { grid-template-columns: repeat(2, 1fr); }
                          .prediction-layout { grid-template-columns: 1fr; } }
@media (max-width: 480px) { main { padding: 24px 14px; }
                          .grid, .probabilities { grid-template-columns: 1fr; } }
"""


def _badge(status: str) -> str:
    """Use only known labels in status markup."""
    return f'<span class="badge {STATUS_CLASSES[status]}">{status}</span>'


def render_dashboard(result: dict[str, Any] | None, refreshed_at: str) -> str:
    """Render a result or a fixed friendly error, escaping external text."""
    if result is None:
        content = """<section class="error" role="alert">
<h2>Live data is temporarily unavailable</h2>
<p>We could not load the latest queue information or prediction.
The dashboard will retry automatically on the next refresh.</p>
<p class="muted">If this continues, check your connection, ThingSpeak environment
configuration, and saved model files.</p></section>"""
    else:
        telemetry, prediction = result["telemetry"], result["prediction"]
        cards = [
            ("Current queue count", f'{telemetry["queue_count"]:,}', "people", "hero"),
            ("Estimated wait time", f'{telemetry["estimated_wait_min"]:.1f}', "minutes", "hero"),
            ("Current status", _badge(telemetry["current_status"]), "", ""),
            ("Queue trend", TREND_TEXT[telemetry["queue_trend"]], "", ""),
            ("Entry rate", f'{telemetry["entry_rate_per_min"]:.2f}', "people / min", ""),
            ("Exit rate", f'{telemetry["exit_rate_per_min"]:.2f}', "people / min", ""),
            ("Net growth rate", f'{telemetry["net_growth_rate_per_min"]:+.2f}', "people / min", ""),
            ("Rolling average queue", f'{telemetry["rolling_avg_queue"]:.2f}', "people", ""),
        ]
        content = '<section class="grid" aria-label="Current queue analytics">'
        for label, value, unit, css_class in cards:
            content += (f'<dl class="card {css_class}"><dt>{label}</dt>'
                        f'<dd class="value">{value}<span class="unit">{unit}</span></dd></dl>')
        content += '</section><section class="prediction">'
        content += '<h2>AI Congestion Prediction - Next 10 Minutes</h2>'
        content += ('<div class="prediction-layout"><div><p class="muted">Predicted status</p>'
                    f'{_badge(prediction["predicted_status"])}</div><div class="probabilities">')
        for label, css_class in STATUS_CLASSES.items():
            probabilities = prediction["probabilities"]
            value = f'{probabilities[label]:.1%}' if probabilities is not None else "Unavailable"
            content += f'<div class="probability {css_class}">{label}<strong>{value}</strong></div>'
        content += '</div></div></section><div class="metadata">'
        content += f'<span>ThingSpeak entry ID: {escape(str(result["entry_id"]))}</span>'
        content += f'<span>Telemetry timestamp: {escape(str(result["created_at"]))}</span></div>'
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="{REFRESH_SECONDS};url=/">
<title>Smart Queue AIoT Dashboard</title><style>{STYLE}</style></head>
<body><main><header><div class="eyebrow">Smart Queue · Local demo</div>
<h1>Smart Queue AIoT Dashboard</h1>
<p class="muted">Current queue activity and a look at the next 10 minutes.</p></header>
{content}
<footer>Last dashboard refresh: {escape(refreshed_at)}<br>
Refreshes automatically every {REFRESH_SECONDS} seconds.</footer>
</main></body></html>"""


class Dashboard:
    """Share one bridge and cache successes and failures across all browser tabs."""

    def __init__(self, bridge: ThingSpeakLive | None = None) -> None:
        # The bridge reads the existing ThingSpeak environment configuration.
        self._bridge = bridge if bridge is not None else ThingSpeakLive()
        self._lock = Lock()
        self._next_fetch = 0.0
        self._result = None

    def response(self, path: str) -> tuple[int, str, bytes]:
        """Return a route response, limiting fetch attempts to once per 20 seconds."""
        route = urlsplit(path).path
        if route == "/health":
            return 200, "text/plain; charset=utf-8", b"OK\n"
        if route != "/":
            return 404, "text/plain; charset=utf-8", b"Not found\n"
        with self._lock:
            if time.monotonic() >= self._next_fetch:
                try:
                    self._result = self._bridge.poll()
                except Exception:
                    # Never send exception messages, URLs, or credentials to the browser/logs.
                    self._result = None
                finally:
                    self._next_fetch = time.monotonic() + REFRESH_SECONDS
            refreshed_at = datetime.now().astimezone().isoformat(timespec="seconds")
            try:
                html = render_dashboard(self._result, refreshed_at)
            except Exception:
                self._result = None
                html = render_dashboard(None, refreshed_at)
            status = 200 if self._result is not None else 503
            return status, "text/html; charset=utf-8", html.encode("utf-8")


def make_handler(dashboard: Dashboard) -> type[BaseHTTPRequestHandler]:
    """Create an HTTP handler that shares the dashboard cache."""
    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, content_type, body = dashboard.response(self.path)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, format: str, *args: Any) -> None:
            # Request URLs can contain secrets supplied accidentally by a browser.
            pass

    return DashboardHandler


def main() -> None:
    """Serve locally until Ctrl+C; no live fetch occurs until the page is requested."""
    with ThreadingHTTPServer((HOST, PORT), make_handler(Dashboard())) as server:
        print(f"Smart Queue AIoT Dashboard: http://{HOST}:{PORT}")
        print("Press Ctrl+C to stop.")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\nDashboard stopped.")


if __name__ == "__main__":
    main()
