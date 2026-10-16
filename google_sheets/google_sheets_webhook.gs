const SHEET_NAME = 'HardwareTelemetry';
const HEADERS = [
  'row_id','received_at_utc','session_id','sample_sequence','queue_count',
  'entry_rate_per_min','exit_rate_per_min','net_growth_rate_per_min',
  'rolling_avg_queue','estimated_wait_min','current_status','queue_trend',
  'entry_sensor','exit_sensor','accepted_entries','accepted_exits',
  'ignored_empty_exits','service_time_min','wait_source','wifi_connected',
  'wifi_status','wifi_stage','wifi_reason','wifi_associated','rssi',
  'wifi_channel','ssid_visible','wifi_auth','ip_ready','internet_state',
  'thingspeak_state','cloud_age_sec'
];

function jsonResponse_(payload) {
  return ContentService.createTextOutput(JSON.stringify(payload))
    .setMimeType(ContentService.MimeType.JSON);
}

function doGet() {
  return jsonResponse_({ok: true, service: 'smart-queue-google-sheets-sync'});
}

function doPost(e) {
  const lock = LockService.getScriptLock();
  lock.waitLock(10000);
  try {
    if (!e || !e.postData || !e.postData.contents) {
      return jsonResponse_({ok: false, error: 'missing_payload'});
    }
    const payload = JSON.parse(e.postData.contents);
    const expectedToken = PropertiesService.getScriptProperties().getProperty('SMART_QUEUE_SYNC_TOKEN');
    if (!expectedToken || typeof payload.sync_token !== 'string' ||
        payload.sync_token !== expectedToken) {
      return jsonResponse_({ok: false, error: 'unauthorized'});
    }
    if (payload.schema_version !== 1 || !Array.isArray(payload.rows) || payload.rows.length > 50) {
      return jsonResponse_({ok: false, error: 'invalid_payload'});
    }

    const spreadsheet = SpreadsheetApp.getActiveSpreadsheet();
    let sheet = spreadsheet.getSheetByName(SHEET_NAME);
    if (!sheet) sheet = spreadsheet.insertSheet(SHEET_NAME);
    if (sheet.getLastRow() === 0) sheet.appendRow(HEADERS);

    const currentHeaders = sheet.getRange(1, 1, 1, HEADERS.length).getValues()[0];
    if (JSON.stringify(currentHeaders) !== JSON.stringify(HEADERS)) {
      return jsonResponse_({ok: false, error: 'header_mismatch'});
    }

    const lastRow = sheet.getLastRow();
    const existing = new Set();
    if (lastRow > 1) {
      sheet.getRange(2, 1, lastRow - 1, 1).getValues().forEach(r => existing.add(String(r[0])));
    }

    const additions = [];
    let duplicates = 0;
    for (const row of payload.rows) {
      if (!row || typeof row !== 'object' || !row.row_id) {
        return jsonResponse_({ok: false, error: 'invalid_row'});
      }
      const id = String(row.row_id);
      if (existing.has(id)) {
        duplicates += 1;
        continue;
      }
      additions.push(HEADERS.map(name => row[name] ?? ''));
      existing.add(id);
    }

    if (additions.length) {
      sheet.getRange(sheet.getLastRow() + 1, 1, additions.length, HEADERS.length).setValues(additions);
    }
    // Revisit duplicate raw rows too: a previous request may have stopped before
    // updating the presentation sheet. Its persisted IDs make retries safe.
    const activityInserted = appendQueueActivity_(spreadsheet, payload.rows);
    SpreadsheetApp.flush();
    return jsonResponse_({ok: true, inserted: additions.length, duplicates: duplicates,
                          activity_inserted: activityInserted});
  } catch (error) {
    return jsonResponse_({ok: false, error: 'server_error'});
  } finally {
    lock.releaseLock();
  }
}


// Eight presentation columns; hidden ninth column is durable retry identity.
const ACTIVITY_SHEET = 'QueueActivity';
const ACTIVITY_HEADERS = ['timestamp', 'queue_count', 'estimated_wait_min',
  'congestion_status', 'trend', 'total_accepted_entries', 'total_accepted_exits',
  'source_session', '_row_id'];
const ACTIVITY_HEARTBEAT_MS = 60000;
const ACTIVITY_WAIT_CHANGE_MIN = 1.0;

function activityRow_(row) {
  const timestamp = Date.parse(row.received_at_utc);
  const sequence = Number(row.sample_sequence);
  const numeric = ['queue_count', 'estimated_wait_min', 'accepted_entries', 'accepted_exits'];
  if (!Number.isFinite(timestamp) || !row.session_id || !row.row_id ||
      !Number.isInteger(sequence) || sequence <= 0 ||
      String(row.row_id) !== String(row.session_id) + ':' + sequence ||
      numeric.some(k => row[k] === '' || row[k] == null ||
        !Number.isFinite(Number(row[k])) || Number(row[k]) < 0) ||
      ['queue_count', 'accepted_entries', 'accepted_exits'].some(k => !Number.isInteger(Number(row[k]))) ||
      !['LOW', 'MEDIUM', 'HIGH'].includes(row.current_status) ||
      !['RISING', 'STABLE', 'FALLING'].includes(row.queue_trend)) return null;
  return [new Date(timestamp).toISOString(), Number(row.queue_count),
    Number(row.estimated_wait_min), row.current_status, row.queue_trend,
    Number(row.accepted_entries), Number(row.accepted_exits),
    'USB/' + String(row.session_id), String(row.row_id)];
}

function appendQueueActivity_(spreadsheet, rows) {
  let sheet = spreadsheet.getSheetByName(ACTIVITY_SHEET);
  if (!sheet) sheet = spreadsheet.insertSheet(ACTIVITY_SHEET);
  if (sheet.getLastRow() === 0) sheet.appendRow(ACTIVITY_HEADERS);
  if (JSON.stringify(sheet.getRange(1, 1, 1, ACTIVITY_HEADERS.length).getValues()[0]) !==
      JSON.stringify(ACTIVITY_HEADERS)) throw new Error('activity_header_mismatch');
  sheet.setFrozenRows(1);
  sheet.hideColumns(9);
  const previous = sheet.getLastRow() > 1
    ? sheet.getRange(2, 1, sheet.getLastRow() - 1, ACTIVITY_HEADERS.length).getValues() : [];
  const ids = new Set(previous.map(r => String(r[8])));
  const latest = new Map();
  previous.forEach(r => latest.set(String(r[7]), r));
  const additions = [];
  // Sequence order is stable within each host session, even if its clock changes.
  const candidates = rows.map(activityRow_).filter(Boolean).sort((a, b) =>
    String(a[7]).localeCompare(String(b[7])) || sequence_(a) - sequence_(b));
  for (const row of candidates) {
    if (ids.has(row[8])) continue;
    const last = latest.get(row[7]);
    if (last && sequence_(row) <= sequence_(last)) continue;
    const meaningful = !last || [1, 3, 4, 5, 6].some(i => row[i] !== last[i]) ||
      Math.abs(row[2] - Number(last[2])) >= ACTIVITY_WAIT_CHANGE_MIN ||
      Date.parse(row[0]) - Date.parse(last[0]) >= ACTIVITY_HEARTBEAT_MS;
    if (!meaningful) continue;
    additions.push(row);
    ids.add(row[8]);
    latest.set(row[7], row);
  }
  if (additions.length) {
    sheet.getRange(sheet.getLastRow() + 1, 1, additions.length, ACTIVITY_HEADERS.length).setValues(additions);
  }
  return additions.length;
}

function sequence_(row) {
  return Number(String(row[8]).slice(String(row[8]).lastIndexOf(':') + 1));
}

// Run once from the editor after updating the deployment. Reads existing raw
// history without deleting it or resetting the PC's acknowledgement ledger.
// Safe to run again: row IDs and per-session sequence checkpoints are persistent.
function refreshQueueActivity() {
  const lock = LockService.getScriptLock();
  lock.waitLock(10000);
  try {
    const spreadsheet = SpreadsheetApp.getActiveSpreadsheet();
    const sheet = spreadsheet.getSheetByName(SHEET_NAME);
    if (!sheet || sheet.getLastRow() < 2) return 0;
    if (JSON.stringify(sheet.getRange(1, 1, 1, HEADERS.length).getValues()[0]) !==
        JSON.stringify(HEADERS)) throw new Error('header_mismatch');
    const rows = sheet.getRange(2, 1, sheet.getLastRow() - 1, HEADERS.length).getValues()
      .map(values => Object.fromEntries(HEADERS.map((key, i) => [key, values[i]])));
    const inserted = appendQueueActivity_(spreadsheet, rows);
    SpreadsheetApp.flush();
    return inserted;
  } finally {
    lock.releaseLock();
  }
}
