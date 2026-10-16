#include <Arduino.h>
#include <Wire.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
// ThingSpeak 2.1.1 checks the pre-core-3 secure-client header guard. This
// compatibility marker selects port 443; the actual client below is TLS-only.
#define WiFiClientSecure_h
#define TS_ENABLE_SSL
#include <ThingSpeak.h>
#include <esp_wifi.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>
#include <hd44780.h>
#include <hd44780ioClass/hd44780_I2Cexp.h>
#include <math.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

// Copy secrets.example.h -> secrets.h and put real credentials only in secrets.h.
// secrets.h is ignored by Git. Never print or commit its contents.
#include "secrets.h"

struct CloudSnapshot;  // Types used by Arduino-generated function prototypes.
struct CloudResult;
enum Reachability : uint8_t;

constexpr uint8_t ENTRY_PIN = 18;
constexpr uint8_t EXIT_PIN = 19;
constexpr uint8_t LCD_SDA_PIN = 21;
constexpr uint8_t LCD_SCL_PIN = 22;
constexpr uint8_t LCD_COLUMNS = 16;
constexpr uint8_t LCD_ROWS = 2;
constexpr uint32_t SERIAL_BAUD = 115200;
constexpr uint32_t DEBOUNCE_MS = 50;
constexpr uint32_t SERIAL_TELEMETRY_INTERVAL_MS = 1000;
constexpr size_t SERIAL_TX_BUFFER_BYTES = 2048;
constexpr size_t SERIAL_LINE_BYTES = 1024;  // Wire limit including newline.
constexpr uint32_t WIFI_RETRY_INTERVAL_MS = 10000;
constexpr uint32_t WIFI_MAX_RETRY_MS = 60000;
constexpr uint32_t WIFI_SCAN_TIMEOUT_MS = 5000;
constexpr uint32_t WIFI_CONNECT_TIMEOUT_MS = 20000;  // Association + DHCP deadline.
constexpr uint32_t UPLOAD_INTERVAL_MS = 20000;
constexpr uint32_t CLOUD_FRESH_MS = 3 * UPLOAD_INTERVAL_MS;
constexpr uint32_t INTERNET_PROBE_INTERVAL_MS = 60000;
constexpr uint32_t CLOUD_CONNECT_TIMEOUT_MS = 3000;
constexpr uint32_t TLS_HANDSHAKE_TIMEOUT_SEC = 5;
constexpr uint32_t CLOUD_TASK_STACK_BYTES = 12288;
constexpr uint32_t MINUTE_MS = 60000;
constexpr uint8_t ANALYTICS_WINDOW_SIZE = 5;
constexpr double TREND_TOLERANCE_PER_MIN = 0.5;
constexpr uint16_t I2C_TIMEOUT_MS = 10;
constexpr uint32_t STARTUP_SCREEN_MS = 1000;
constexpr uint32_t SCREEN_ROTATION_MS = 3000;
constexpr uint32_t DISPLAY_REFRESH_MS = 200;
constexpr uint8_t SERVICE_HISTORY_SIZE = 5;
constexpr double FALLBACK_SERVICE_MIN = 2.0;
// Demo assumption, not a universal service limit: reject implausibly rapid
// departures as throughput measurements, but still count every accepted exit.
constexpr uint32_t MIN_PLAUSIBLE_SERVICE_INTERVAL_MS = 10000;
constexpr uint8_t MIN_MEASURED_SERVICE_INTERVALS = 2;
static_assert(MIN_MEASURED_SERVICE_INTERVALS <= SERVICE_HISTORY_SIZE,
              "Measured history must fit the rolling buffer");
// No accepted departure for ten minutes expires both timing baseline and mean.
// The next accepted exit starts timing again; an idle gap is never a sample.
constexpr uint32_t SERVICE_HISTORY_EXPIRY_MS = 10 * MINUTE_MS;
constexpr double MS_PER_MINUTE = 60000.0;
constexpr double MAX_DISPLAY_WAIT_MIN = 9999.9;

struct DebouncedSensor {
  uint8_t pin;
  int rawState = HIGH;
  int stableState = HIGH;
  uint32_t lastRawChangeMs = 0;

  void begin() {
    pinMode(pin, INPUT);
    rawState = digitalRead(pin);
    stableState = rawState;
    lastRawChangeMs = millis();
    // A sensor blocked at startup must clear before its first entry/exit event.
  }

  bool detectedEvent(uint32_t now) {
    const int reading = digitalRead(pin);
    if (reading != rawState) {
      rawState = reading;
      lastRawChangeMs = now;
    }
    if (rawState == stableState || uint32_t(now - lastRawChangeMs) < DEBOUNCE_MS) {
      return false;
    }
    const int previousState = stableState;
    stableState = rawState;
    // ACTIVE LOW: count only a debounced CLEAR -> DETECTED edge.
    return previousState == HIGH && stableState == LOW;
  }
};

struct ServiceHistory {
  uint32_t intervalsMs[SERVICE_HISTORY_SIZE] = {};
  uint8_t count = 0;
  uint8_t next = 0;
  uint32_t previousExitMs = 0;
  bool havePreviousExit = false;

  void expire(uint32_t now) {
    if (havePreviousExit && uint32_t(now - previousExitMs) >= SERVICE_HISTORY_EXPIRY_MS) {
      count = next = 0;
      havePreviousExit = false;
    }
  }

  void recordExit(uint32_t now) {
    expire(now);
    if (havePreviousExit) {
      // Unsigned subtraction handles millis() rollover.
      const uint32_t interval = now - previousExitMs;
      if (interval >= MIN_PLAUSIBLE_SERVICE_INTERVAL_MS) {
        intervalsMs[next] = interval;
        next = (next + 1) % SERVICE_HISTORY_SIZE;
        if (count < SERVICE_HISTORY_SIZE) {
          ++count;
        }
      }
    }
    // Always advance the anchor, even for rejected timing measurements.
    // Rapid exits must never accumulate into one artificial plausible interval.
    previousExitMs = now;
    havePreviousExit = true;
  }

  bool hasMeasuredEstimate() const {
    return count >= MIN_MEASURED_SERVICE_INTERVALS;
  }

  double averageMinutes() const {
    if (!hasMeasuredEstimate()) {
      return FALLBACK_SERVICE_MIN;
    }
    uint64_t sumMs = 0;  // Five uint32_t intervals must not overflow the sum.
    for (uint8_t index = 0; index < count; ++index) {
      sumMs += intervalsMs[index];
    }
    const double average = double(sumMs) / count / MS_PER_MINUTE;
    return isfinite(average) && average > 0 ? average : FALLBACK_SERVICE_MIN;
  }
};

// Five minute buckets include the current partial minute and up to four full
// minutes. Rates use elapsed minutes represented, not a fixed startup divisor.
struct MinuteBucket {
  uint32_t entries = 0;
  uint32_t exits = 0;
};

struct LocalAnalytics {
  MinuteBucket buckets[ANALYTICS_WINDOW_SIZE] = {};
  uint8_t currentBucket = 0;
  uint8_t bucketCount = 1;
  uint32_t bucketStartedMs = 0;
  uint32_t samples[ANALYTICS_WINDOW_SIZE] = {};
  uint32_t sampleTimes[ANALYTICS_WINDOW_SIZE] = {};
  uint8_t sampleCount = 0;
  uint8_t nextSample = 0;

  void begin(uint32_t now) {
    bucketStartedMs = now;
  }

  void update(uint32_t now, uint32_t currentQueue) {
    const uint32_t elapsedMinutes = uint32_t(now - bucketStartedMs) / MINUTE_MS;
    if (elapsedMinutes == 0) {
      return;
    }
    // Bound catch-up work even after an unusually long pause. No old events
    // survive five bucket advances. All timer arithmetic tolerates rollover.
    const uint32_t advances = elapsedMinutes < ANALYTICS_WINDOW_SIZE
                                  ? elapsedMinutes : ANALYTICS_WINDOW_SIZE;
    for (uint32_t step = 0; step < advances; ++step) {
      currentBucket = (currentBucket + 1) % ANALYTICS_WINDOW_SIZE;
      buckets[currentBucket] = MinuteBucket{};
      if (bucketCount < ANALYTICS_WINDOW_SIZE) {
        ++bucketCount;
      }
    }
    bucketStartedMs += elapsedMinutes * MINUTE_MS;
    if (elapsedMinutes > 1) {
      // Missing observations are not invented or treated as adjacent minutes.
      sampleCount = 0;
      nextSample = 0;
    }
    samples[nextSample] = currentQueue;
    sampleTimes[nextSample] = now;
    nextSample = (nextSample + 1) % ANALYTICS_WINDOW_SIZE;
    if (sampleCount < ANALYTICS_WINDOW_SIZE) {
      ++sampleCount;
    }
  }

  void recordEntry() { ++buckets[currentBucket].entries; }
  void recordExit() { ++buckets[currentBucket].exits; }

  void rates(uint32_t now, double& entryRate, double& exitRate) const {
    uint64_t entries = 0;
    uint64_t exits = 0;
    for (uint8_t index = 0; index < ANALYTICS_WINDOW_SIZE; ++index) {
      entries += buckets[index].entries;
      exits += buckets[index].exits;
    }
    const double minutes = (bucketCount - 1) +
                           double(uint32_t(now - bucketStartedMs)) / MS_PER_MINUTE;
    entryRate = minutes > 0 ? double(entries) / minutes : 0;
    exitRate = minutes > 0 ? double(exits) / minutes : 0;
  }

  double averageQueue(uint32_t currentQueue) const {
    // At most four historical minute samples plus the live queue observation.
    // Never wait for a boundary before reflecting a newly accepted entry.
    const uint8_t historyCount = sampleCount < ANALYTICS_WINDOW_SIZE - 1
                                     ? sampleCount : ANALYTICS_WINDOW_SIZE - 1;
    uint64_t sum = currentQueue;
    for (uint8_t index = 0; index < historyCount; ++index) {
      sum += samples[(nextSample + ANALYTICS_WINDOW_SIZE - 1 - index) % ANALYTICS_WINDOW_SIZE];
    }
    return double(sum) / (historyCount + 1);
  }

  int trendCode(uint32_t now, uint32_t currentQueue) const {
    const uint8_t newest = (nextSample + ANALYTICS_WINDOW_SIZE - 1) % ANALYTICS_WINDOW_SIZE;
    const double recentChange = double(currentQueue) - (sampleCount ? samples[newest] : 0);
    // Two-person movement since the latest sample is meaningful immediately;
    // a one-person fluctuation alone cannot trigger this fast path.
    if (fabs(recentChange) > 1) {
      return recentChange > 0 ? 1 : -1;
    }
    if (sampleCount == 0) { return 0; }
    const uint8_t oldest = sampleCount == ANALYTICS_WINDOW_SIZE ? nextSample : 0;
    const double change = double(currentQueue) - double(samples[oldest]);
    const double minutes = double(uint32_t(now - sampleTimes[oldest])) / MS_PER_MINUTE;
    const double slope = minutes > 0 ? change / minutes : 0;
    if (fabs(change) <= 1 || fabs(slope) <= TREND_TOLERANCE_PER_MIN) {
      return 0;
    }
    return slope > 0 ? 1 : -1;
  }
};

LocalAnalytics analytics;

DebouncedSensor entrySensor{ENTRY_PIN};
DebouncedSensor exitSensor{EXIT_PIN};
ServiceHistory serviceHistory;
uint32_t queueCount = 0;
uint32_t totalEntries = 0;
uint32_t totalExits = 0;
uint32_t ignoredEmptyExits = 0;

// Auto-detect backpack address/pin mapping; expected hardware address is 0x27.
hd44780_I2Cexp lcd;
bool lcdAvailable = false;
bool startupScreen = true;
uint8_t screen = 0;
uint32_t screenStartedMs = 0;
uint32_t lastDisplayRefreshMs = 0;
char desiredLines[LCD_ROWS][LCD_COLUMNS + 1] = {};
char displayedLines[LCD_ROWS][LCD_COLUMNS + 1] = {};

void acceptEntry() {
  ++queueCount;
  ++totalEntries;
  analytics.recordEntry();
  Serial.print("ENTRY accepted | Queue: ");
  Serial.println(queueCount);
}

void acceptExit(uint32_t now) {
  if (queueCount == 0) {
    if (ignoredEmptyExits < UINT32_MAX) { ++ignoredEmptyExits; }
    Serial.println("EXIT ignored: queue already empty");
    return;
  }
  --queueCount;
  ++totalExits;
  analytics.recordExit();
  serviceHistory.recordExit(now);
  Serial.print("EXIT accepted | Queue: ");
  Serial.println(queueCount);
}

const char* queueStatus() {
  if (queueCount <= 3) {
    return "LOW";
  }
  if (queueCount <= 8) {
    return "MEDIUM";
  }
  return "HIGH";
}

double estimatedWaitMinutes() {
  // Estimated time until a NEW arrival (not yet included in queueCount) reaches
  // one service counter: people already ahead * mean service minutes/person.
  // Inter-departure time is a throughput proxy; residual service is not modeled.
  return double(queueCount) * serviceHistory.averageMinutes();
}

void setDisplayLine(uint8_t row, const char* text) {
  // Pad every row to erase old digits without clearing the LCD.
  snprintf(desiredLines[row], sizeof(desiredLines[row]), "%-16.16s", text);
}

void formatCount(char* buffer, size_t size, uint32_t value) {
  const int length = snprintf(buffer, size, "%lu", static_cast<unsigned long>(value));
  if (length >= static_cast<int>(size)) {
    // Display-only overflow marker; internal and Serial counts stay exact.
    memset(buffer, '+', size - 1);
    buffer[size - 1] = '\0';
  }
}

void prepareQueueScreen() {
  char line[LCD_COLUMNS + 1];
  char countText[10];  // Nine digits fit after "QUEUE: ".
  formatCount(countText, sizeof(countText), queueCount);
  snprintf(line, sizeof(line), "QUEUE: %s", countText);
  setDisplayLine(0, line);
  const double wait = estimatedWaitMinutes();
  if (wait > MAX_DISPLAY_WAIT_MIN) {
    setDisplayLine(1, "WAIT: >9999 MIN");
  } else {
    snprintf(line, sizeof(line), "WAIT: %.1f MIN", wait);
    setDisplayLine(1, line);
  }
}

void prepareStatusScreen() {
  char line[LCD_COLUMNS + 1];
  const char* status = queueStatus();
  snprintf(line, sizeof(line), "STATUS: %s", strcmp(status, "MEDIUM") == 0 ? "MED" : status);
  setDisplayLine(0, line);
  char entriesText[5];
  char exitsText[5];
  formatCount(entriesText, sizeof(entriesText), totalEntries);
  formatCount(exitsText, sizeof(exitsText), totalExits);
  snprintf(line, sizeof(line), "IN:%s OUT:%s", entriesText, exitsText);
  setDisplayLine(1, line);
}

void disableDisplay(const char* reason) {
  lcdAvailable = false;
  Serial.print(reason);
  Serial.println("; sensor counting continues.");
}

void updateDisplay(uint32_t now) {
  if (!lcdAvailable) {
    return;
  }
  bool screenChanged = false;
  if (startupScreen && uint32_t(now - screenStartedMs) >= STARTUP_SCREEN_MS) {
    startupScreen = false;
    screenStartedMs = now;
    screenChanged = true;
  } else if (!startupScreen && uint32_t(now - screenStartedMs) >= SCREEN_ROTATION_MS) {
    screen = 1 - screen;
    screenStartedMs = now;
    screenChanged = true;
  }
  if (!startupScreen && (screenChanged || uint32_t(now - lastDisplayRefreshMs) >= DISPLAY_REFRESH_MS)) {
    lastDisplayRefreshMs = now;
    if (screen == 0) {
      prepareQueueScreen();
    } else {
      prepareStatusScreen();
    }
  }

  // Send at most one changed character per loop, with a bounded I2C timeout.
  // Abort on the first error; a disconnected LCD cannot cause repeated waits.
  for (uint8_t row = 0; row < LCD_ROWS; ++row) {
    for (uint8_t column = 0; column < LCD_COLUMNS; ++column) {
      if (desiredLines[row][column] != displayedLines[row][column]) {
        if (lcd.setCursor(column, row) != 0 || lcd.write(uint8_t(desiredLines[row][column])) != 1) {
          disableDisplay("LCD update failed");
          return;
        }
        displayedLines[row][column] = desiredLines[row][column];
        return;
      }
    }
  }
}

void initializeDisplay() {
  if (!Wire.begin(LCD_SDA_PIN, LCD_SCL_PIN)) {
    disableDisplay("I2C initialization failed");
    return;
  }
  Wire.setTimeOut(I2C_TIMEOUT_MS);
  const int status = lcd.begin(LCD_COLUMNS, LCD_ROWS);
  if (status != 0) {
    Serial.print("LCD initialization failed. Error code: ");
    Serial.println(status);
    disableDisplay("LCD unavailable");
    return;
  }
  if (lcd.backlight() != 0) {
    disableDisplay("LCD backlight initialization failed");
    return;
  }
  lcdAvailable = true;
  screenStartedMs = millis();
  setDisplayLine(0, "SMART QUEUE");
  setDisplayLine(1, "SYSTEM READY");
  Serial.println("LCD initialized successfully");
}

// V2 wire enums: changing these values requires a versioned parser change.
enum WiFiStage : uint8_t {
  WIFI_STAGE_IDLE = 0, WIFI_STAGE_SCANNING = 1, WIFI_STAGE_SSID_NOT_FOUND = 2,
  WIFI_STAGE_CONNECTING = 3, WIFI_STAGE_AUTH_FAILED = 4,
  WIFI_STAGE_CONNECTED_NO_IP = 5, WIFI_STAGE_CONNECTED = 6,
  WIFI_STAGE_DISCONNECTED = 7
};
enum Reachability : uint8_t { NET_UNKNOWN = 0, NET_ONLINE = 1, NET_OFFLINE = 2 };

// The event task only updates this small snapshot under a critical section.
// It never prints, scans, touches queue counters, or starts a network request.
struct WiFiEventState {
  bool associated = false;
  bool ipReady = false;
  uint8_t reason = 0;
  int auth = -1;
  uint32_t disconnectSequence = 0;
  uint32_t generation = 0;
};
portMUX_TYPE wifiEventMux = portMUX_INITIALIZER_UNLOCKED;
WiFiEventState wifiEvents;
WiFiEventState networkState;  // Main-loop-owned copy.
WiFiStage wifiStage = WIFI_STAGE_IDLE;
uint32_t wifiStageStartedMs = 0;
uint32_t wifiRetryStartedMs = 0;
uint32_t wifiRetryDelayMs = WIFI_RETRY_INTERVAL_MS;
uint32_t nextRetryDelayMs = WIFI_RETRY_INTERVAL_MS;
uint32_t reportedDisconnectSequence = 0;
bool wifiRetryPending = false;
bool wifiAttemptActive = false;
bool hadIP = false;
int ssidVisible = -1;
int detectedAuth = -1;
int connectedRSSI = 0;
int connectedChannel = 0;
uint32_t lastRadioSampleMs = 0;

void onWiFiEvent(WiFiEvent_t event, WiFiEventInfo_t info) {
  portENTER_CRITICAL(&wifiEventMux);
  switch (event) {
    case ARDUINO_EVENT_WIFI_STA_CONNECTED:
      wifiEvents.associated = true;
      wifiEvents.auth = int(info.wifi_sta_connected.authmode);
      break;
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      wifiEvents.ipReady = true;
      break;
    case ARDUINO_EVENT_WIFI_STA_LOST_IP:
      wifiEvents.ipReady = false;
      ++wifiEvents.generation;
      break;
    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
      wifiEvents.associated = wifiEvents.ipReady = false;
      wifiEvents.reason = info.wifi_sta_disconnected.reason;
      ++wifiEvents.disconnectSequence;
      ++wifiEvents.generation;
      break;
    case ARDUINO_EVENT_WIFI_STA_STOP:
      wifiEvents.associated = wifiEvents.ipReady = false;
      ++wifiEvents.generation;
      break;
    default: break;
  }
  portEXIT_CRITICAL(&wifiEventMux);
}

const char* wifiReasonText(uint8_t reason) {
  switch (reason) {
    case WIFI_REASON_AUTH_FAIL: return "authentication failed";
    case WIFI_REASON_NO_AP_FOUND: return "AP not found";
    case WIFI_REASON_BEACON_TIMEOUT: return "beacon timeout";
    case WIFI_REASON_ASSOC_FAIL: return "association failed";
    case WIFI_REASON_HANDSHAKE_TIMEOUT: return "handshake timeout (cause undetermined)";
    case WIFI_REASON_4WAY_HANDSHAKE_TIMEOUT: return "four-way handshake timeout (cause undetermined)";
    case WIFI_REASON_ASSOC_LEAVE: return "station left AP";
    case WIFI_REASON_AUTH_EXPIRE: return "authentication expired";
    default: return "other SDK reason; consult reason code";
  }
}

void scheduleWiFiRetry(uint32_t now) {
  if (wifiRetryPending) { return; }
  wifiRetryPending = true;
  wifiAttemptActive = false;
  wifiRetryStartedMs = now;
  wifiRetryDelayMs = nextRetryDelayMs;
  nextRetryDelayMs = nextRetryDelayMs < WIFI_MAX_RETRY_MS / 2
                        ? nextRetryDelayMs * 2 : WIFI_MAX_RETRY_MS;
  Serial.printf("WiFi retry scheduled | seconds %lu\n", (unsigned long)(wifiRetryDelayMs / 1000));
}

void beginWiFiScan(uint32_t now) {
  wifiRetryPending = false;
  wifiAttemptActive = false;
  ssidVisible = detectedAuth = -1;
  WiFi.scanDelete();
  wifiStage = WIFI_STAGE_SCANNING;
  wifiStageStartedMs = now;
  // Async scan: results polled later, at most 120 ms/channel, five-second deadline.
  const int result = WiFi.scanNetworks(true, true, false, 120);
  Serial.println("WiFi scan: starting (configured SSID is never printed)");
  if (result == WIFI_SCAN_FAILED) {
    wifiStage = WIFI_STAGE_DISCONNECTED;
    Serial.println("WiFi scan: failed; visibility UNKNOWN");
    scheduleWiFiRetry(now);
  }
}

void startWiFi() {
  WiFi.persistent(false);
  WiFi.onEvent(onWiFiEvent);
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(false);  // This state machine owns retries and deadlines.
  WiFi.setScanTimeout(WIFI_SCAN_TIMEOUT_MS);
  Serial.println("WiFi mode: station");
  Serial.println("WiFi connection: starting");
  beginWiFiScan(millis());
}

void updateWiFi(uint32_t now) {
  portENTER_CRITICAL(&wifiEventMux);
  networkState = wifiEvents;
  portEXIT_CRITICAL(&wifiEventMux);
  const bool ipReady = networkState.ipReady && WiFi.status() == WL_CONNECTED;
  networkState.ipReady = ipReady;
  if (networkState.disconnectSequence != reportedDisconnectSequence) {
    reportedDisconnectSequence = networkState.disconnectSequence;
    Serial.printf("WiFi disconnected | reason code %u | %s\n",
                  networkState.reason, wifiReasonText(networkState.reason));
    // Only an explicit AUTH_FAIL reason establishes this stage. Timeouts don't.
    if (wifiStage != WIFI_STAGE_SCANNING && !ipReady) {
      wifiStage = networkState.reason == WIFI_REASON_AUTH_FAIL
                      ? WIFI_STAGE_AUTH_FAILED : WIFI_STAGE_DISCONNECTED;
      scheduleWiFiRetry(now);
    }
  }
  if (ipReady) {
    if (!hadIP) {
      if (wifiStage == WIFI_STAGE_SCANNING) {
        esp_wifi_scan_stop();
        WiFi.scanDelete();
      }
      hadIP = true;
      wifiRetryPending = wifiAttemptActive = false;
      nextRetryDelayMs = WIFI_RETRY_INTERVAL_MS;
      wifiStage = WIFI_STAGE_CONNECTED;
      connectedRSSI = WiFi.RSSI();
      connectedChannel = WiFi.channel();
      detectedAuth = networkState.auth;
      Serial.printf("WiFi connected | IP %s | RSSI %d | channel %d | auth %d\n",
                    WiFi.localIP().toString().c_str(), connectedRSSI, connectedChannel, detectedAuth);
      // SNTP runs asynchronously. TLS stays disabled until clock time is valid.
      configTime(0, 0, "pool.ntp.org", "time.cloudflare.com");
    }
    if (uint32_t(now - lastRadioSampleMs) >= 5000) {
      lastRadioSampleMs = now;
      connectedRSSI = WiFi.RSSI();
      connectedChannel = WiFi.channel();
    }
    return;
  }
  connectedRSSI = connectedChannel = 0;
  if (hadIP) {
    hadIP = false;
    wifiStage = networkState.associated ? WIFI_STAGE_CONNECTED_NO_IP : WIFI_STAGE_DISCONNECTED;
    Serial.println("WiFi IP unavailable; local counting continues");
    WiFi.disconnectAsync(false, false);
    scheduleWiFiRetry(now);
  }
  if (wifiStage == WIFI_STAGE_SCANNING) {
    const int count = WiFi.scanComplete();
    if (count == WIFI_SCAN_RUNNING && uint32_t(now - wifiStageStartedMs) < WIFI_SCAN_TIMEOUT_MS) { return; }
    if (count < 0) {
      esp_wifi_scan_stop();
      WiFi.scanDelete();
      wifiStage = WIFI_STAGE_DISCONNECTED;
      Serial.println("WiFi scan: failed/timed out; visibility UNKNOWN");
      scheduleWiFiRetry(now);
      return;
    }
    int best = -1;
    for (int index = 0; index < count; ++index) {
      if (WiFi.SSID(index) == WIFI_SSID && (best < 0 || WiFi.RSSI(index) > WiFi.RSSI(best))) { best = index; }
    }
    ssidVisible = best >= 0 ? 1 : 0;
    if (best >= 0) {
      detectedAuth = int(WiFi.encryptionType(best));
      Serial.printf("WiFi scan: configured SSID FOUND | RSSI %ld | channel %ld | auth %d\n",
                    (long)WiFi.RSSI(best), (long)WiFi.channel(best), detectedAuth);
    } else {
      Serial.println("WiFi scan: configured SSID NOT FOUND (hidden SSIDs may not be discoverable)");
    }
    WiFi.scanDelete();
    if (ssidVisible == 0) {
      wifiStage = WIFI_STAGE_SSID_NOT_FOUND;
      scheduleWiFiRetry(now);
      return;
    }
    wifiStage = WIFI_STAGE_CONNECTING;
    wifiStageStartedMs = now;
    wifiAttemptActive = true;
    Serial.println("WiFi connecting...");
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
    return;
  }
  if (wifiAttemptActive) {
    if (networkState.associated) { wifiStage = WIFI_STAGE_CONNECTED_NO_IP; }
    if (uint32_t(now - wifiStageStartedMs) >= WIFI_CONNECT_TIMEOUT_MS) {
      Serial.println("WiFi connection deadline reached; authentication cause UNKNOWN");
      wifiStage = WIFI_STAGE_DISCONNECTED;
      WiFi.disconnectAsync(false, false);
      scheduleWiFiRetry(now);
    }
  }
  if (wifiRetryPending && uint32_t(now - wifiRetryStartedMs) >= wifiRetryDelayMs) {
    // Cancel any SDK-internal initial retry before starting the next survey.
    WiFi.disconnectAsync(false, false);
    beginWiFiScan(now);
  }
}

// Only the upload worker owns this client and the ThingSpeak library state.
// Queue/LCD state remains owned by loop(); queues transfer snapshots by value.
// Use the installed ESP32 core's Mozilla CA bundle. No pinned leaf certificate,
// insecure mode, or plaintext fallback. Keep Arduino core/bundle updated.
extern const uint8_t caBundleStart[] asm("_binary_x509_crt_bundle_start");
extern const uint8_t caBundleEnd[] asm("_binary_x509_crt_bundle_end");
WiFiClientSecure thingSpeakClient;
constexpr int CLOUD_CLOCK_NOT_READY = -1000;

void configureTLS(WiFiClientSecure& client) {
  client.setCACertBundle(caBundleStart, size_t(caBundleEnd - caBundleStart));
  client.setConnectionTimeout(CLOUD_CONNECT_TIMEOUT_MS);
  client.setHandshakeTimeout(TLS_HANDSHAKE_TIMEOUT_SEC);
}
struct CloudSnapshot {
  uint32_t networkGeneration;
  uint32_t queueCount;
  double entryRate;
  double exitRate;
  double netGrowthRate;
  double rollingAverageQueue;
  double estimatedWait;
  int statusCode;
  int trendCode;
};

struct CloudResult {
  int code;
  uint32_t queueCount;
  uint32_t networkGeneration;
  bool probePerformed;
  Reachability internet;
  int tlsError;
};

QueueHandle_t uploadRequests = nullptr;
QueueHandle_t uploadResults = nullptr;
bool cloudBusy = false;
// Network freshness is main-loop-owned; worker results arrive by queue copy.
bool latestCloudUploadSucceeded = false;
bool haveCloudSuccess = false;
bool haveCloudAttempt = false;
uint32_t lastCloudSuccessMs = 0;
Reachability internetState = NET_UNKNOWN;
uint32_t lastInternetResultMs = 0;
uint32_t observedNetworkGeneration = 0;

Reachability currentInternetState(uint32_t now) {
  if (!networkState.ipReady) { return NET_OFFLINE; }
  return uint32_t(now - lastInternetResultMs) <= 2 * INTERNET_PROBE_INTERVAL_MS
             ? internetState : NET_UNKNOWN;
}

Reachability currentThingSpeakState(uint32_t now) {
  if (!networkState.ipReady) { return NET_OFFLINE; }
  if (haveCloudSuccess && latestCloudUploadSucceeded &&
      uint32_t(now - lastCloudSuccessMs) < CLOUD_FRESH_MS) { return NET_ONLINE; }
  return haveCloudAttempt ? NET_OFFLINE : NET_UNKNOWN;
}
uint32_t lastSerialTelemetryMs = 0;
uint32_t lastUploadFinishedMs = 0;

int writeSnapshot(const CloudSnapshot& snapshot) {
  // Format numeric fields in the worker to preserve uint32 counts and avoid
  // the library float overload's range limit. No String building in loop().
  const double fields[] = {
    // Fields 1-8: queue, entry rate, exit rate, net growth, average queue,
    // dynamic wait, status (LOW=0/MEDIUM=1/HIGH=2), trend (-1/0/1).
    double(snapshot.queueCount), snapshot.entryRate, snapshot.exitRate,
    snapshot.netGrowthRate, snapshot.rollingAverageQueue, snapshot.estimatedWait,
    double(snapshot.statusCode), double(snapshot.trendCode)
  };
  for (uint8_t index = 0; index < 8; ++index) {
    char value[48];
    snprintf(value, sizeof(value), index == 0 || index >= 6 ? "%.0f" : "%.3f", fields[index]);
    const int code = ThingSpeak.setField(index + 1, String(value));
    if (code != 200) {
      return code;
    }
  }
  return ThingSpeak.writeFields(THINGSPEAK_CHANNEL_ID, THINGSPEAK_WRITE_API_KEY);
}

void cloudUploadTask(void*) {
  configureTLS(thingSpeakClient);
  ThingSpeak.begin(thingSpeakClient);  // TS_ENABLE_SSL + compatibility guard -> 443.
  CloudSnapshot snapshot;
  bool haveProbed = false;
  uint32_t lastProbeMs = 0;
  uint32_t probeGeneration = 0;
  for (;;) {
    // DNS/TCP/TLS/HTTP may wait, but only this worker ever performs them.
    if (xQueueReceive(uploadRequests, &snapshot, portMAX_DELAY) != pdTRUE) { continue; }
    CloudResult result{TS_ERR_CONNECT_FAILED, snapshot.queueCount,
                       snapshot.networkGeneration, false, NET_UNKNOWN, 0};
    if (WiFi.status() == WL_CONNECTED) {
      // Do not bypass certificate-date validation when NTP is blocked.
      if (time(nullptr) < 1735689600) {  // 2025-01-01 UTC; reject an unset RTC.
        result.code = CLOUD_CLOCK_NOT_READY;
      } else {
        const uint32_t now = millis();
        if (!haveProbed || snapshot.networkGeneration != probeGeneration ||
            uint32_t(now - lastProbeMs) >= INTERNET_PROBE_INTERVAL_MS) {
          // Independent, low-frequency public TLS reachability check. Failure
          // means this probe failed, not proof that every internet host is down.
          WiFiClientSecure probe;
          configureTLS(probe);
          result.internet = probe.connect("example.com", 443) ? NET_ONLINE : NET_OFFLINE;
          probe.stop();
          result.probePerformed = true;
          haveProbed = true;
          lastProbeMs = millis();
          probeGeneration = snapshot.networkGeneration;
        }
        result.code = writeSnapshot(snapshot);
        char tlsDescription[96];  // Never print library text or arbitrary response bodies.
        result.tlsError = thingSpeakClient.lastError(tlsDescription, sizeof(tlsDescription));
        thingSpeakClient.stop();
      }
    }
    xQueueOverwrite(uploadResults, &result);
  }
}

void startCloud() {
  uploadRequests = xQueueCreate(1, sizeof(CloudSnapshot));
  uploadResults = xQueueCreate(1, sizeof(CloudResult));
  if (uploadRequests == nullptr || uploadResults == nullptr ||
      xTaskCreate(cloudUploadTask, "queue_cloud", CLOUD_TASK_STACK_BYTES,
                  nullptr, 1, nullptr) != pdPASS) {
    if (uploadRequests != nullptr) { vQueueDelete(uploadRequests); }
    if (uploadResults != nullptr) { vQueueDelete(uploadResults); }
    uploadRequests = nullptr;
    uploadResults = nullptr;
    Serial.println("ThingSpeak worker unavailable; local counting continues.");
    return;
  }
  lastUploadFinishedMs = millis();
  Serial.println("ThingSpeak telemetry ready | Minimum upload interval: 20 seconds");
}

// Local state is owned by loop(). The worker receives only copies through the
// existing RTOS queues; never read worker/client state directly from Serial.
CloudSnapshot captureTelemetry(uint32_t now) {
  CloudSnapshot snapshot{};
  snapshot.networkGeneration = networkState.generation;
  snapshot.queueCount = queueCount;
  analytics.rates(now, snapshot.entryRate, snapshot.exitRate);
  snapshot.netGrowthRate = snapshot.entryRate - snapshot.exitRate;
  snapshot.rollingAverageQueue = analytics.averageQueue(queueCount);
  snapshot.estimatedWait = estimatedWaitMinutes();
  const char* status = queueStatus();
  snapshot.statusCode = strcmp(status, "LOW") == 0 ? 0 :
                        strcmp(status, "MEDIUM") == 0 ? 1 : 2;
  snapshot.trendCode = analytics.trendCode(now, queueCount);
  return snapshot;
}

void updateSerialTelemetry(uint32_t now) {
  if (uint32_t(now - lastSerialTelemetryMs) < SERIAL_TELEMETRY_INTERVAL_MS) { return; }
  lastSerialTelemetryMs = now;
  const CloudSnapshot snapshot = captureTelemetry(now);
  const Reachability cloud = currentThingSpeakState(now);
  const long cloudAge = haveCloudSuccess ? long(uint32_t(now - lastCloudSuccessMs) / 1000) : -1;
  char line[SERIAL_LINE_BYTES + 1];
  const int length = snprintf(line, sizeof(line),
      "SQ|v=2|q=%lu|er=%.3f|xr=%.3f|ng=%.3f|avg=%.3f|wait=%.3f|status=%d|trend=%d|wifi=%d|cloud=%d"
      "|entry_sensor=%d|exit_sensor=%d|accepted_entries=%lu|accepted_exits=%lu|ignored_empty_exits=%lu"
      "|service_time_min=%.3f|wait_source=%d|wifi_status=%d|wifi_stage=%u|wifi_reason=%u"
      "|wifi_associated=%d|rssi=%d|wifi_channel=%d|ssid_visible=%d|wifi_auth=%d|ip_ready=%d"
      "|internet=%u|thingspeak_state=%u|cloud_age_sec=%ld\n",
      (unsigned long)snapshot.queueCount, snapshot.entryRate, snapshot.exitRate,
      snapshot.netGrowthRate, snapshot.rollingAverageQueue, snapshot.estimatedWait,
      snapshot.statusCode, snapshot.trendCode, networkState.ipReady ? 1 : 0, cloud == NET_ONLINE ? 1 : 0,
      entrySensor.stableState == LOW ? 1 : 0, exitSensor.stableState == LOW ? 1 : 0,
      (unsigned long)totalEntries, (unsigned long)totalExits, (unsigned long)ignoredEmptyExits,
      serviceHistory.averageMinutes(), serviceHistory.hasMeasuredEstimate() ? 1 : 0,
      int(WiFi.status()), unsigned(wifiStage), unsigned(networkState.reason),
      networkState.associated ? 1 : 0, connectedRSSI, connectedChannel, ssidVisible,
      detectedAuth, networkState.ipReady ? 1 : 0, unsigned(currentInternetState(now)),
      unsigned(cloud), cloudAge);
  // A complete bounded record or nothing: never wait for a backed-up UART.
  if (length > 0 && length <= int(SERIAL_LINE_BYTES) && Serial.availableForWrite() >= length) {
    Serial.write(reinterpret_cast<const uint8_t*>(line), length);
  }
}

void updateCloud(uint32_t now) {
  if (networkState.generation != observedNetworkGeneration) {
    observedNetworkGeneration = networkState.generation;
    latestCloudUploadSucceeded = false;
    internetState = NET_UNKNOWN;
  }
  // Expire success explicitly so unsigned millis rollover cannot revive it.
  if (latestCloudUploadSucceeded && uint32_t(now - lastCloudSuccessMs) >= CLOUD_FRESH_MS) {
    latestCloudUploadSucceeded = false;
    Serial.println("ThingSpeak status expired; no recent successful upload");
  }
  if (internetState != NET_UNKNOWN && uint32_t(now - lastInternetResultMs) > 2 * INTERNET_PROBE_INTERVAL_MS) {
    internetState = NET_UNKNOWN;
  }
  if (uploadRequests == nullptr) { return; }
  CloudResult result;
  if (xQueueReceive(uploadResults, &result, 0) == pdTRUE) {
    cloudBusy = false;
    lastUploadFinishedMs = now;
    if (result.networkGeneration == networkState.generation && networkState.ipReady) {
      haveCloudAttempt = true;
      latestCloudUploadSucceeded = result.code == 200;
      if (result.probePerformed) {
        internetState = result.internet;
        lastInternetResultMs = now;
        Serial.printf("Internet TLS probe: %s (example.com)\n",
                      result.internet == NET_ONLINE ? "ONLINE" : "OFFLINE");
      }
      if (result.code == 200) {
        haveCloudSuccess = true;
        lastCloudSuccessMs = now;
        // A verified external HTTPS upload also proves internet reachability.
        internetState = NET_ONLINE;
        lastInternetResultMs = now;
        Serial.printf("ThingSpeak upload OK | Queue: %lu\n", (unsigned long)result.queueCount);
      } else if (result.code == CLOUD_CLOCK_NOT_READY) {
        Serial.println("ThingSpeak HTTPS waiting for valid clock (NTP); no insecure fallback");
      } else {
        Serial.printf("ThingSpeak upload failed | code %d | TLS code %d\n", result.code, result.tlsError);
      }
    } else {
      Serial.println("ThingSpeak result discarded: network changed during request");
    }
  }
  // Minimum 20 seconds after completion. No missed-observation replay or burst.
  if (cloudBusy || !networkState.ipReady ||
      uint32_t(now - lastUploadFinishedMs) < UPLOAD_INTERVAL_MS) { return; }
  const CloudSnapshot snapshot = captureTelemetry(now);
  if (xQueueSend(uploadRequests, &snapshot, 0) == pdTRUE) { cloudBusy = true; }
}

void setup() {
  Serial.setTxBufferSize(SERIAL_TX_BUFFER_BYTES);
  Serial.begin(SERIAL_BAUD);
  Serial.println("Smart Queue System Starting");
  Serial.printf("Entry sensor: GPIO %u ACTIVE LOW\n", ENTRY_PIN);
  Serial.printf("Exit sensor: GPIO %u ACTIVE LOW\n", EXIT_PIN);
  Serial.printf("LCD SDA: GPIO %u\n", LCD_SDA_PIN);
  Serial.printf("LCD SCL: GPIO %u\n", LCD_SCL_PIN);
  entrySensor.begin();
  exitSensor.begin();
  initializeDisplay();
  startWiFi();
  analytics.begin(millis());
  startCloud();
}

void loop() {
  const uint32_t now = millis();
  serviceHistory.expire(now);
  analytics.update(now, queueCount);
  const bool entryDetected = entrySensor.detectedEvent(now);
  const bool exitDetected = exitSensor.detectedEvent(now);
  // Entry is processed first if both sensors produce an event in this pass.
  if (entryDetected) {
    acceptEntry();
  }
  if (exitDetected) {
    acceptExit(now);
  }
  updateDisplay(now);
  updateWiFi(millis());
  updateCloud(now);
  updateSerialTelemetry(now);
}
