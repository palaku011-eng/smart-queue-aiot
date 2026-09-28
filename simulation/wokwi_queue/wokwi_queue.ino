#include <Wire.h>
#include <LiquidCrystal_I2C.h>

#define ENTRY_SENSOR 18
#define EXIT_SENSOR 19

#define RED_LED 4
#define GREEN_LED 5

#define SDA_PIN 21
#define SCL_PIN 22

LiquidCrystal_I2C lcd(0x27, 16, 2);

int entryCount = 0;
int exitCount = 0;
int queueCount = 0;

bool lastEntryState = HIGH;
bool lastExitState = HIGH;

const float SERVICE_TIME_MIN = 2.0;

String getQueueStatus() {
  if (queueCount <= 3) return "LOW";
  if (queueCount <= 8) return "MEDIUM";
  return "HIGH";
}

void updateDisplay() {
  float waitTime = queueCount * SERVICE_TIME_MIN;
  String status = getQueueStatus();

  if (status == "HIGH") {
    digitalWrite(RED_LED, HIGH);
    digitalWrite(GREEN_LED, LOW);
  } else {
    digitalWrite(RED_LED, LOW);
    digitalWrite(GREEN_LED, HIGH);
  }

  lcd.clear();

  lcd.setCursor(0, 0);
  lcd.print("QUEUE:");
  lcd.print(queueCount);

  lcd.setCursor(9, 0);
  lcd.print(status);

  lcd.setCursor(0, 1);
  lcd.print("WAIT:");
  lcd.print(waitTime, 1);
  lcd.print(" MIN");

  Serial.println("====================");

  Serial.print("Entries: ");
  Serial.println(entryCount);

  Serial.print("Exits: ");
  Serial.println(exitCount);

  Serial.print("Queue: ");
  Serial.println(queueCount);

  Serial.print("Status: ");
  Serial.println(status);

  Serial.print("Estimated Wait: ");
  Serial.print(waitTime, 1);
  Serial.println(" minutes");
}

void setup() {
  Serial.begin(115200);

  pinMode(ENTRY_SENSOR, INPUT_PULLUP);
  pinMode(EXIT_SENSOR, INPUT_PULLUP);

  pinMode(RED_LED, OUTPUT);
  pinMode(GREEN_LED, OUTPUT);

  Wire.begin(SDA_PIN, SCL_PIN);

  lcd.init();
  lcd.backlight();

  lcd.clear();
  lcd.setCursor(0, 0);
  lcd.print("SMART QUEUE");

  lcd.setCursor(0, 1);
  lcd.print("SYSTEM READY");

  digitalWrite(GREEN_LED, HIGH);
  digitalWrite(RED_LED, LOW);

  Serial.println("SMART QUEUE SYSTEM READY");

  delay(1500);

  updateDisplay();
}

void loop() {
  bool entryState = digitalRead(ENTRY_SENSOR);
  bool exitState = digitalRead(EXIT_SENSOR);

  if (lastEntryState == HIGH && entryState == LOW) {
    entryCount++;
    queueCount++;

    Serial.println(">>> PERSON ENTERED");
    updateDisplay();
  }

  if (lastExitState == HIGH && exitState == LOW) {
    if (queueCount > 0) {
      queueCount--;
      exitCount++;

      Serial.println("<<< PERSON EXITED");
    } else {
      Serial.println("EXIT IGNORED - QUEUE EMPTY");
    }

    updateDisplay();
  }

  lastEntryState = entryState;
  lastExitState = exitState;

  delay(20);
}
