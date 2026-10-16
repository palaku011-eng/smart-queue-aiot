#pragma once

// Copy to secrets.h; keep real credentials only in that Git-ignored file.
// One WPA2-personal network (WPA/WPA2 mixed also works); no Enterprise or portal.
// Prefer a visible 2.4 GHz SSID. SSID/password/API key are never printed.
// HTTPS uses the installed ESP32 core CA bundle; no secret certificate setting.
// Allow DNS, NTP (clock sync), and HTTPS. TLS fails closed if clock sync fails.

#define WIFI_SSID "YOUR_WIFI_NAME"
#define WIFI_PASSWORD "YOUR_WIFI_PASSWORD"
#define THINGSPEAK_CHANNEL_ID 3506484UL
#define THINGSPEAK_WRITE_API_KEY "YOUR_THINGSPEAK_WRITE_API_KEY"
