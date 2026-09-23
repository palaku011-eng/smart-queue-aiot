\# Smart Queue AIoT - Project Specification



\## Goal



Build an AIoT-based smart queue management system that monitors queue activity in real time, estimates waiting time, stores historical data, and predicts future queue congestion using machine learning.



\## Hardware Configuration



Confirmed:



\- ESP32 board/model: ESP32 DevKit V1 (ESP32-WROOM-32)

\- Entry IR sensor OUT: GPIO 18

\- Exit IR sensor OUT: GPIO 19

\- IR sensor active state when object is detected: LOW

\- LCD type: 16x2 I2C

\- LCD I2C address: 0x27

\- LCD SDA: GPIO 21

\- LCD SCL: GPIO 22

\- LCD VCC: ESP32 VN / 5V

\- LCD GND: ESP32 GND



Arduino board profile:

\- Board name: DOIT ESP32 DEVKIT V1

\- FQBN: esp32:esp32:esp32doit-devkit-v1

\- ESP32 Arduino core version: 3.3.11



Hardware note: Verify the LCD I2C backpack's voltage-level compatibility with ESP32 3.3V GPIO because the backpack is powered from 5V.



\## System Architecture



IR Sensors

\-> ESP32

\-> Local Queue Analytics

\-> LCD

\-> Wi-Fi

\-> ThingSpeak

\-> Historical Dataset

\-> Python ML

\-> Future Queue Prediction



\## ESP32 Responsibilities



The ESP32 firmware will:



\- Detect entry and exit events

\- Maintain queue count

\- Prevent duplicate detections

\- Calculate entry rate

\- Calculate exit/service rate

\- Estimate waiting time

\- Determine queue trend

\- Update LCD

\- Connect to Wi-Fi

\- Upload aggregated data to ThingSpeak



Cloud connectivity must NOT block local queue counting.



\## Cloud Platform



Initial platform:



ThingSpeak



Data expected to include:



\- Current queue count

\- Entry count/rate

\- Exit count/rate

\- Estimated waiting time

\- Queue trend

\- Current queue level

\- AI predicted queue level



\## Machine Learning Goal



The ML model should predict FUTURE queue condition rather than simply classify the current queue.



Initial prediction horizon:



10 minutes



Possible output classes:



\- LOW

\- MEDIUM

\- HIGH



Potential model inputs:



\- Current queue

\- Entry rate

\- Exit rate

\- Service rate

\- Hour of day

\- Day of week

\- Queue change over recent intervals

\- Rolling average queue length

\- Recent queue trend



Initial candidate models:



\- Decision Tree

\- Random Forest



Models will be evaluated before selecting the final model.



\## Development Strategy



Because hardware is being developed separately, software development will begin using simulated queue data.



Development order:



1\. Project setup

2\. Queue simulator

3\. Queue analytics engine

4\. Synthetic dataset generation

5\. ML development

6\. ThingSpeak integration

7\. ESP32 firmware

8\. Hardware integration

9\. Real data collection

10\. ML retraining/evaluation



\## Design Principles



\- Keep hardware-specific settings configurable.

\- Never hard-code passwords or API keys into committed files.

\- Local queue counting must continue even if Wi-Fi/cloud is unavailable.

\- Avoid unnecessary ML when deterministic logic is sufficient.

\- ML should provide predictive value.

\- Design data structures with future multi-lane support in mind.

