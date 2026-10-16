# QueueActivity deployment and offline verification

The PC still saves every accepted V2 USB sample to
`data/real/hardware_telemetry.csv` before the existing background sync sends it.
The authentication contract is unchanged: the configured
`SMART_QUEUE_GOOGLE_SHEETS_WEBHOOK` and `SMART_QUEUE_SYNC_TOKEN` remain private.
Do not reset the CSV or its `.google_synced.log` acknowledgement ledger.

## Compact Google view

`HardwareTelemetry` remains the complete raw sheet. `QueueActivity` has eight
visible columns: timestamp, queue count, estimated wait, congestion, trend,
total accepted entries, total accepted exits, and USB/session identifier.
A hidden ninth `_row_id` column preserves retry identity; do not delete or edit it.

The first observation of each host session is included. Subsequent observations
are included when queue/status/trend or accepted counters change, the estimated
wait differs from the last published observation by at least one minute, or
60 seconds have passed since that observation. Rates and small wait fluctuations
do not flood this view. A heartbeat requires a received reading; no synthetic
rows are generated during disconnects. Device counters may reset on ESP32 reboot.

Raw and compact writes use the existing script lock. Duplicate raw requests also
repair a missing compact write. Compact IDs and per-session sequence checkpoints
are read from the sheet on each request, so retries/restarts are idempotent.
The PC acknowledges batches only after a successful response and durable ledger
write. Failed requests remain pending under the existing bounded retry schedule.

## Update the existing Apps Script deployment

1. Stop this PC's dashboard with Ctrl+C, so collection/sync is paused during the
   initial backfill. Do not delete or clear any CSV, ledger, sheet, or properties.
2. Open the existing Google spreadsheet, then **Extensions > Apps Script**.
3. Replace the existing webhook code with `google_sheets_webhook.gs` from this
   directory and save. Keep the existing spreadsheet binding and the existing
   `SMART_QUEUE_SYNC_TOKEN` script property unchanged. Do not paste secrets into
   the source code. Do not create a second competing `doPost` function.
4. Select **refreshQueueActivity** in the editor and click **Run**. Authorize it
   if prompted. This creates the compact view from the already uploaded raw
   history without changing that history. Run this before enabling the new
   deployment so older history is processed first. It is safe to rerun; it does
   not insert older sequence numbers behind a session's published checkpoint.
5. Choose **Deploy > Manage deployments**, edit the existing web-app deployment
   (pencil), select **New version**, and **Deploy**. Retain the current working
   execution/access settings. Editing the existing deployment keeps its `/exec`
   URL and the PC's environment variables unchanged. Saving code alone does not
   update a versioned deployment. Do not switch the PC to a `/dev` test URL.
6. Restart the dashboard in the same configured PowerShell environment. Confirm
   pending raw samples drain and that QueueActivity updates on actual changes or
   a heartbeat. Briefly disconnect/reconnect the PC's internet and restart the
   dashboard; retries must not duplicate `_row_id` values in either sheet.
7. If a header mismatch is reported, preserve the existing sheet and inspect its
   headers; the code intentionally refuses to overwrite an incompatible sheet.

Official deployment instructions:
https://developers.google.com/apps-script/concepts/deployments

## Exact offline hardware test

1. Connect the ESP32 over USB. Close Arduino Serial Monitor and any other process
   holding its COM port. Use the existing firmware; do not compile or upload.
2. In PowerShell at the repository root, use the already configured environment:

   ```powershell
   $env:SMART_QUEUE_DATA_SOURCE = "local"
   # Only if automatic detection is ambiguous, use the actual device COM port:
   # $env:SMART_QUEUE_SERIAL_PORT = "COM5"
   .\.venv\Scripts\python.exe -m dashboard.app
   ```

   Keep `SMART_QUEUE_DISABLE_ML` at its existing setting. AI requires the existing
   local model/runtime; this update neither retrains nor repairs that runtime.
3. Open `http://127.0.0.1:8000/admin` and
   `http://127.0.0.1:8000/audience`. Then disconnect the PC from the internet and
   disable the ESP32's access point/router while leaving USB connected.
4. Fully block and clear the entry beam three times, then the exit beam once.
   Verify both views follow the resulting observed queue, estimated wait and
   congestion. Wi-Fi/upload indicators must not gate those updates. If the local
   predictor is available, its forecast should also update without internet.
5. On the admin view select Queue, Wait Time, Entry vs Exit, and Congestion
   History. Try Last 15 minutes, Last hour, and All recorded time. Hover/tap
   actual observations. Historical gaps/session boundaries are not filled in.
   Entry vs Exit shows reported people/minute rates, not cumulative counters.
6. Download **Real Hardware CSV** while offline. Confirm collected rows are
   present and the download/refresh did not create duplicate samples. The
   exported sync flag is derived from the ledger; the source CSV is unchanged.
7. Unplug USB, wait at least six seconds, and verify live freshness changes and
   neither view presents an old forecast as current. Saved charts/export remain
   available. Use All recorded time to find older sessions outside a recent
   window. Reconnect USB and confirm live readings resume.
8. Stop/restart the dashboard and verify historical readings remain. Reconnect
   internet; configured Google sync should drain pending rows. Inspect the raw
   sheet and compact view for unique IDs. This Google step requires the manual
   Apps Script deployment above; it cannot be verified while offline.

## Limits

- No hardware upload, real Google deployment, or live account mutation is done
  by these repository changes. Tests use local fixtures and an Apps Script mock.
- Charts return at most the latest 8,000 actual observations in a selected range;
  truncation is stated on-screen. Raw CSV/export retains the full history.
- History validates timestamps/numbers/labels and excludes malformed rows without
  rewriting raw evidence. An incompatible CSV header produces an error rather
  than an automatic migration.
- Existing collection persists V2 diagnostic telemetry. Legacy records still
  display normally but do not acquire diagnostic fields or fabricated history.
- Full raw sync is preserved and still consumes Google Sheets capacity. Large
  backfills/long-running sheets remain subject to Apps Script execution and
  spreadsheet limits. The backfill reads existing raw history in one operation.
- Local HTTP views are not an authentication boundary. Keep the default loopback
  binding. Forecast accuracy/model settings are unchanged; estimates are labeled.
