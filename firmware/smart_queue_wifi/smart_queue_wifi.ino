#include <Arduino.h>
#include <Wire.h>
#include <WiFi.h>
#include <hd44780.h>
#include <hd44780ioClass/hd44780_I2Cexp.h>
#include <math.h>
#include <stdio.h>
#include <string.h>

// Copy secrets.example.h -> secrets.h and put real credentials only in secrets.h.
// secrets.h is ignored by Git. Never print or commit its contents.
#include "secrets.h"

constexpr uint8_t ENTRY_PIN = 18;
constexpr uint8_t EXIT_PIN = 19;
constexpr uint8_t LCD_SDA_PIN = 21;
constexpr uint8_t LCD_SCL_PIN = 22;
constexpr uint8_t LCD_COLUMNS = 16;
constexpr uint8_t LCD_ROWS = 2;
constexpr uint32_t SERIAL_BAUD = 115200;
constexpr uint32_t DEBOUNCE_MS = 50;
constexpr uint32_t WIFI_RETRY_INTERVAL_MS = 10000;
constexpr uint16_t I2C_TIMEOUT_MS = 10;
constexpr uint32_t STARTUP_SCREEN_MS = 1000;
constexpr uint32_t SCREEN_ROTATION_MS = 3000;
constexpr uint32_t DISPLAY_REFRESH_MS = 200;
constexpr uint8_t SERVICE_HISTORY_SIZE = 5;
constexpr double FALLBACK_SERVICE_MIN = 2.0;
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

  void recordExit(uint32_t now) {
    if (havePreviousExit) {
      // Unsigned subtraction handles millis() rollover; zero is not an interval.
      const uint32_t interval = now - previousExitMs;
      if (interval > 0) {
        intervalsMs[next] = interval;
        next = (next + 1) % SERVICE_HISTORY_SIZE;
        if (count < SERVICE_HISTORY_SIZE) {
          ++count;
        }
      }
    }
    previousExitMs = now;
    havePreviousExit = true;
  }

  double averageMinutes() const {
    if (count == 0) {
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

DebouncedSensor entrySensor{ENTRY_PIN};
DebouncedSensor exitSensor{EXIT_PIN};
ServiceHistory serviceHistory;
uint32_t queueCount = 0;
uint32_t totalEntries = 0;
uint32_t totalExits = 0;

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
  Serial.print("ENTRY accepted | Queue: ");
  Serial.println(queueCount);
}

void acceptExit(uint32_t now) {
  if (queueCount == 0) {
    Serial.println("EXIT ignored: queue already empty");
    return;
  }
  --queueCount;
  ++totalExits;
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

bool wifiWasConnected = false;
uint32_t lastWiFiAttemptMs = 0;

void startWiFi() {
  WiFi.persistent(false);  // Keep credentials out of persistent Wi-Fi storage.
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(false);  // This sketch owns the timed retry schedule.
  Serial.println("WiFi mode: station");
  Serial.println("WiFi connection: starting");
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  lastWiFiAttemptMs = millis();
}

void updateWiFi(uint32_t now) {
  const bool connected = WiFi.status() == WL_CONNECTED;
  if (connected) {
    if (!wifiWasConnected) {
      wifiWasConnected = true;
      Serial.println("WiFi connected");
      Serial.print("IP: ");
      Serial.println(WiFi.localIP());
    }
    return;
  }

  if (wifiWasConnected) {
    wifiWasConnected = false;
    lastWiFiAttemptMs = now;
    Serial.println("WiFi disconnected");
  }
  // Unsigned subtraction remains safe when millis() rolls over.
  if (uint32_t(now - lastWiFiAttemptMs) >= WIFI_RETRY_INTERVAL_MS) {
    lastWiFiAttemptMs = now;
    Serial.println("WiFi connection: retrying");
    // Reuse the configured credentials; this starts a request without waiting.
    WiFi.reconnect();
  }
}

void setup() {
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
}

void loop() {
  const uint32_t now = millis();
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
}
