#include <Wire.h>
#include <hd44780.h>
#include <hd44780ioClass/hd44780_I2Cexp.h>

// Auto-detect the backpack address and pin mapping; expected address is 0x27.
hd44780_I2Cexp lcd;

void setup() {
  Serial.begin(115200);
  Wire.begin(21, 22);

  const int status = lcd.begin(16, 2);
  if (status != 0) {
    Serial.print("LCD initialization failed. Error code: ");
    Serial.println(status);
    return;
  }

  lcd.backlight();
  lcd.setCursor(0, 0);
  lcd.print("SMART QUEUE");
  lcd.setCursor(0, 1);
  lcd.print("SYSTEM READY");
  Serial.println("LCD initialized successfully");
}

void loop() {
  delay(100);
}
