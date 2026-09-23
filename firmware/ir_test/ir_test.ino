#include <Arduino.h>

constexpr unsigned long DEBOUNCE_MS = 50;

struct DebouncedSensor {
  uint8_t pin;
  const char* name;
  int rawState = HIGH;
  int stableState = HIGH;
  unsigned long lastRawChangeMs = 0;

  void begin() {
    pinMode(pin, INPUT);
    // Establish the initial state silently; report only later changes.
    rawState = digitalRead(pin);
    stableState = rawState;
    lastRawChangeMs = millis();
  }

  void update(unsigned long now) {
    const int reading = digitalRead(pin);
    if (reading != rawState) {
      rawState = reading;
      lastRawChangeMs = now;
    }

    // Unsigned subtraction keeps the stability timer safe across millis() wrap.
    if (rawState != stableState && now - lastRawChangeMs >= DEBOUNCE_MS) {
      stableState = rawState;
      Serial.print(name);
      Serial.print(" sensor: ");
      // The IR sensors are active LOW: LOW = DETECTED, HIGH = CLEAR.
      Serial.println(stableState == LOW ? "DETECTED" : "CLEAR");
    }
  }
};

DebouncedSensor entrySensor{18, "ENTRY"};
DebouncedSensor exitSensor{19, "EXIT"};

void setup() {
  Serial.begin(115200);
  entrySensor.begin();
  exitSensor.begin();
}

void loop() {
  const unsigned long now = millis();
  entrySensor.update(now);
  exitSensor.update(now);
}
