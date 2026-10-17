# 🎥 Smart Queue AIoT | Demo Guide

A compact walkthrough for showcasing the working system without overstating its capabilities.

## Before you record

- Connect ESP32 over USB and close the Arduino Serial Monitor.
- Launch the dashboard using the virtual environment and correct COM port.
- Confirm the entry and exit sensors are clear at boot.
- Use your known-working **visible 2.4 GHz WPA2 hotspot** when demonstrating ThingSpeak.
- Keep credentials, webhook URLs, tokens, Wi-Fi passwords, and API keys out of the recording.

## Suggested 2-minute recording

| Time | Show | What to say |
|---|---|---|
| 0:00–0:20 | Hardware + Admin dashboard | “IR sensors count the queue at the ESP32 edge.” |
| 0:20–0:45 | Entry and exit passes | “The queue, status, and waiting estimate update with accepted events.” |
| 0:45–1:05 | Audience dashboard + AI | “Visitors see a simple display; AI forecasts congestion about ten minutes ahead.” |
| 1:05–1:25 | Local history chart + Queue Events CSV | “Real events are persisted locally and can be exported without internet.” |
| 1:25–1:45 | Disconnect laptop Wi-Fi and ESP32 access point, leave USB | “The local monitoring path continues when cloud connectivity is unavailable.” |
| 1:45–2:00 | Trigger another sensor, show pending sync | “Data collection continues; optional cloud synchronization can resume later.” |

Only state that a cloud upload or Sheets sync succeeded when a current success indicator or actual new remote row confirms it. The dashboard's **ESP32 Wi-Fi** indicator is not the laptop's Wi-Fi indicator.

## What the numbers mean

- **Queue count**: accepted entries minus accepted exits, floored at zero; assumes correctly installed sensors in a controlled passage.
- **Estimated wait**: number of people ahead × estimated service time per person for a **new arrival at one counter**. Uses a calibrated baseline until sufficient plausible service intervals are observed.
- **Current LOW/MEDIUM/HIGH**: thresholds based on current queue count: `LOW ≤ 3`, `MEDIUM 4–8`, `HIGH ≥ 9`.
- **AI forecast**: a separate predicted status for approximately ten minutes ahead, learned from synthetic data.
- **Local CSV**: full snapshots, offline persistence and chart history.
- **Queue Events CSV**: concise accepted event changes, intended for demo/reporting.
- **Google Sheets QueueActivity**: concise online-synced activity history, not an independent sensor feed.

## Handling common questions

**Does it require Wi-Fi?**  
No for the local USB demo. ESP32 local counting, LCD, USB telemetry, Python dashboard, charts, local AI (if installed) and CSV recording work without internet. ThingSpeak and Google Sheets updates require connectivity.

**Is the AI accuracy proven in real queues?**  
Not yet. The project has held-out **synthetic** evaluation; real-world validation is future work.

**Why can HIGH current congestion and LOW future congestion coexist?**  
They refer to different times. The forecast is a model estimate, not a guaranteed outcome.

**Why isn't waiting time exact?**  
The prototype infers throughput from recent exits or a configured baseline. It does not know the exact individual service duration, multiple-counter effects, or the remaining service time of the current person.

**Why doesn't Google Sheets match the raw CSV row count?**  
Raw CSV stores high-frequency snapshots. QueueActivity keeps meaningful activity plus periodic heartbeat updates, so fewer rows are expected.

## Release check

At `v1.0`, the owner reported **339 Python tests passing** and firmware upload verification. These are development checks; repeat a physical run at the demonstration venue. Do not commit `secrets.h`, the raw real hardware dataset, or the Google sync ledger.
