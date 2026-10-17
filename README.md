<div align="center">

# 🚦 Smart Queue AIoT

### Know the queue. Predict the rush. Keep moving.

**An offline-first smart queue management system built with ESP32, IR sensors, real-time analytics, and machine learning.**

Track arrivals and exits, estimate waiting time, predict near-future congestion, and turn live hardware readings into useful decisions, even when the internet goes down.

![ESP32](https://img.shields.io/badge/Hardware-ESP32-1B4965?style=for-the-badge)
![Python](https://img.shields.io/badge/Backend-Python-3670A0?style=for-the-badge&logo=python&logoColor=white)
![AI](https://img.shields.io/badge/AI-scikit--learn-F7931E?style=for-the-badge)
![Offline first](https://img.shields.io/badge/Mode-OFFLINE--FIRST-12B886?style=for-the-badge)
![Version](https://img.shields.io/badge/Release-v1.0-6574CD?style=for-the-badge)

**[Features](#-what-makes-it-different) · [Screenshots](#-inside-the-control-center) · [Architecture](#-how-it-works) · [Quick Start](#-quick-start) · [Demo](docs/DEMO_GUIDE.md)**

</div>

---

## ✨ The idea

Long, unpredictable queues frustrate visitors and leave staff guessing. **Smart Queue AIoT** turns two IR sensor events into a live picture of the queue, an estimated wait for a new arrival, and a **10-minute-ahead congestion forecast**.

Its design principle is simple:

> **The internet is an enhancement, not a requirement for counting a queue.**

The ESP32 continues counting locally. A USB-connected laptop can show the live dashboard, run the AI model, save real readings, and export CSV files without Wi-Fi. When connectivity is available, the system can also upload telemetry to **ThingSpeak** and synchronize collected data to **Google Sheets**.

## 🌟 What makes it different

| Capability | What you get |
|---|---|
| 🧮 **Edge counting** | Entry and exit IR sensors with independent debounce, re-arming, and protection against negative queue counts. |
| ⏱️ **Adaptive wait estimation** | A single-counter estimate based on a calibrated baseline or recent plausible exit intervals. |
| 🤖 **10-minute AI forecast** | Predicts **LOW / MEDIUM / HIGH** future congestion from current queue metrics. |
| 🖥️ **Two dashboard experiences** | An **Admin Control Center** for monitoring and exports, plus a clean **Audience Display**. |
| 📈 **Interactive history** | Queue, waiting-time, entry-vs-exit, and congestion charts from **local CSV**, including offline. |
| 🔌 **Offline-first operation** | USB telemetry, local AI, counting, and CSV collection work without internet. |
| ☁️ **Optional cloud sync** | ThingSpeak uploads plus Google Sheets synchronization with pending retries. |
| 📤 **Useful exports** | A clean **Queue Events CSV** for accepted changes, and a detailed **Raw Hardware CSV** for audit. |
| 🚨 **Staff guidance** | Clearly labelled rule-based recommendations based on observed congestion. |

## 🖼️ Inside the control center

**Admin Control Center**: live system status, congestion, forecasts, recommendations, and downloads.

![Admin control center showing active ESP32 USB, Wi-Fi and ThingSpeak connectivity](docs/screenshots/admin-online.png)

<details>
<summary><strong>See the audience display and historical charts</strong></summary>

### Audience display

Visitor-friendly queue count, wait estimate, current congestion, and AI outlook.

![Audience display for the queue](docs/screenshots/audience-display.png)

### Local historical analytics

Live queue history without requiring the cloud.

![Local CSV queue history chart](docs/screenshots/local-analytics.png)

</details>

> Screenshots are from real demonstration sessions, not a publicly hosted web application. Live values vary with sensor events and network conditions.

## 🧠 How it works

```mermaid
flowchart TD
    A[Entry IR Sensor] --> C[ESP32 edge logic]
    B[Exit IR Sensor] --> C
    C --> D[Queue count + wait estimate]
    D --> E[16x2 LCD + indicators]
    C --> F[USB serial telemetry]
    F --> G[Local Python collector]
    G --> H[(Persistent local CSV)]
    G --> I[ML congestion forecast]
    H --> J[Interactive offline charts]
    I --> K[Admin + Audience dashboards]
    J --> K
    C -. Optional Wi-Fi .-> L[ThingSpeak]
    H -. Retry when online .-> M[Google Sheets]
    style C fill:#12354b,color:#ffffff,stroke:#24c7ab
    style H fill:#12354b,color:#ffffff,stroke:#24c7ab
    style K fill:#12354b,color:#ffffff,stroke:#24c7ab
```

**Two independent connectivity paths:**

- **Local path:** ESP32 → USB → Python → CSV / local AI / dashboards.
- **Optional online path:** ESP32 → Wi-Fi → ThingSpeak; laptop → internet → Google Sheets.

The dashboard distinguishes local USB freshness, ESP32 Wi-Fi status, ThingSpeak upload status, and Google Sheets synchronization. A successful laptop internet connection does **not** imply the ESP32 is connected.

## 🛠️ Hardware & technology

| Hardware | Software / services |
|---|---|
| ESP32 DevKit V1 (ESP32-WROOM-32) | Arduino framework and ESP32 core |
| Entry IR sensor on **GPIO 18** | Python and pyserial |
| Exit IR sensor on **GPIO 19** | scikit-learn, pandas |
| 16×2 I²C LCD on **GPIO 21/22** (address `0x27`) | Python local HTTP dashboard |
| Status LEDs on **GPIO 4/5** | ThingSpeak and Google Apps Script / Google Sheets |

IR sensors are configured **active LOW**. The deployed firmware uses non-blocking detection and handles Wi-Fi failures without stopping local queue operations.

## 🚀 Quick start

**Requirements:** Windows laptop, Python virtual environment, a USB-connected ESP32 running the project firmware, and the dependencies in `requirements.txt`. Arduino CLI is needed only to compile/upload firmware.

```powershell
# From the repository root (PowerShell)
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# Local-first demo, no internet required
$env:SMART_QUEUE_DATA_SOURCE = "local"
$env:SMART_QUEUE_SERIAL_PORT = "COM8"  # replace with your actual ESP32 port
.\.venv\Scripts\python.exe -m dashboard.app
```

Open **[Admin Dashboard](http://127.0.0.1:8000/admin)** or **[Audience Display](http://127.0.0.1:8000/audience)** on the same laptop.

> **ML setup:** Trained `.joblib` model files are not committed. If cloning on a fresh machine, generate/train/export the model using the scripts in `data/` and `ml/` before expecting local AI predictions. The dashboard should not claim a prediction when the model is missing.

### Firmware and Wi-Fi setup

Copy `firmware/smart_queue_cloud/secrets.example.h` to `firmware/smart_queue_cloud/secrets.h`, then fill in **your own** Wi-Fi and ThingSpeak credentials. Keep `secrets.h` private; it is ignored by Git.

```powershell
arduino-cli compile --fqbn esp32:esp32:esp32doit-devkit-v1firmware/smart_queue_cloud
# Close all serial monitors and the dashboard before flashing
arduino-cli compile --upload -p COM8 --fqbn esp32:esp32:esp32doit-devkit-v1firmware/smart_queue_cloud
```

The classic ESP32 uses **2.4 GHz Wi-Fi**. Ordinary WPA/WPA2 personal hotspots are the intended setup; captive portals and enterprise login networks require separate support. If Wi-Fi fails, the **USB-only dashboard still works**.

### Optional Google Sheets sync

The local CSV is always written first. The Google Sheets webhook is configured in the **Python process**, not firmware. Set the environment variables in the same terminal that starts the dashboard:

```powershell
$env:SMART_QUEUE_GOOGLE_SHEETS_WEBHOOK = "YOUR_DEPLOYED_APPS_SCRIPT_WEB_APP_URL"
$env:SMART_QUEUE_SYNC_TOKEN = "YOUR_PRIVATE_SYNC_TOKEN"
```

See **[Google Sheets setup and deployment](google_sheets/README.md)**. Do not publish real webhook URLs, tokens, Wi-Fi passwords, ThingSpeak API keys, or private datasets.

## 🧪 Model & evaluation

The congestion model uses **eight current-time features**, including queue count, entry/exit rates, growth rate, rolling queue average, estimated wait, current status, and queue trend.

| Measure | Reported result |
|---|---:|
| Forecast horizon | **10 minutes** |
| Synthetic training dataset | **22,000 rows** |
| Selected model | **Decision Tree** |
| Held-out synthetic accuracy | **76.1%** |
| Held-out synthetic macro F1 | **0.722** |
| Python regression suite at `v1.0` | **339 tests passed** (local Windows run) |

**Evaluation note:** Model accuracy is measured on **held-out synthetic data**, not a validated real-world dataset. Predicted percentages are model estimates, not a guarantee of actual queue conditions. Waiting time is a single-counter throughput estimate, not a measured promise for an individual visitor.

## 🗂️ Repository map

```text
analytics/       Queue metrics and state engine
cloud/           ThingSpeak bridge and cloud history
dashboard/      Local Admin + Audience web UI
data/           Synthetic generation and local real-data folder
firmware/       ESP32 firmware and hardware examples
google_sheets/  Apps Script webhook + deployment instructions
local_live/     USB serial bridge, CSV persistence, sync ledger
ml/             Model training, export and prediction
simulation/     Deterministic simulator and Wokwi simulation
tests/          Automated regression tests
docs/           Documentation, demo guide and screenshots
```

## 🎬 Demonstration & proof

A convincing live demo shows: **sensor entry → queue increases → AI forecast → local CSV/Queue Events export → internet removed → sensor events still update the screen → internet restored → optional cloud sync resumes**.

Use the **[2-minute demo guide](docs/DEMO_GUIDE.md)** for the full checklist. The demo video can be added to the repo later after reviewing it for secrets and personal information. This README does not claim a public live deployment.

## 🧭 Future roadmap

- Validate and retrain forecasts with a larger, varied real-world dataset.
- Support multiple queues and service counters.
- Add mobile/token notifications and operations analytics.
- Evaluate improved sensing (ToF, camera-based counting) and deployment enclosures.

---

<div align="center">

**Built to keep queues visible, decisions informed, and the core experience running offline.** 💚

<sub>Project release: v1.0 · ESP32 + Python + ML + local-first dashboards</sub>

</div>
