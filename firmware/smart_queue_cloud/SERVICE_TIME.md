# Service-time reliability and stabilization verification

The estimated wait is for a **new arrival at one service counter**, before that
arrival is included in the queue count:

`estimated_wait_min = queue_count * average_service_minutes_per_person`

An empty queue therefore has zero estimated wait. Queue counting is independent
of whether exit timing is accepted as a throughput measurement.

Before stabilization, any positive interval between accepted exits entered the
five-sample rolling average, and just one interval enabled measured estimates.
Rapid manual sensor triggers could therefore imply unrealistically fast service.

The baseline remains **2.0 minutes/person**. The configurable demo assumption
`MIN_PLAUSIBLE_SERVICE_INTERVAL_MS = 10000` rejects intervals below ten seconds.
It is not a universal physical law; choose an operational minimum from actual
service observations before deployment elsewhere.

At least two plausible intervals (normally requiring three accepted exits) are
needed before using the mean of up to five most recent plausible intervals.
Every accepted exit advances the timing anchor, including rejected rapid timing.
Thus a sequence of one-second exits never builds one artificial ten-second
measurement. Rejected timing still decrements the queue and increments accepted
exit totals normally. Ignored exits at an empty queue do neither and do not
advance the accepted-exit timing anchor.

After ten minutes without an accepted exit, both history and timing anchor expire.
The next accepted exit only establishes a new anchor. Unsigned 32-bit subtraction
preserves interval and expiry calculations through millis rollover. The normal
loop must continue checking expiry; arbitrary outages spanning a full millis
cycle cannot be distinguished by a 32-bit clock alone.

Telemetry field names are unchanged. `wait_source=0` means baseline (including
zero or one plausible interval); `wait_source=1` means measured history with at
least two plausible intervals. `service_time_min` reports the same service time
used by the wait calculation. No parser/schema changes are required.

Limits: inter-departure spacing is a throughput proxy, not a direct measurement
of each person's service duration. Residual service time, multiple counters,
nonstationary staffing and queue abandonment are not modeled. Plausibility
filtering cannot prove that a sensor event was a real service completion.

## AI/display safeguards

The saved synthetic-trained model is not retrained or altered. Current congestion
and future congestion may legitimately differ. Dashboard predictions must have a
valid LOW/MEDIUM/HIGH label, a ten-minute horizon, and valid model probabilities
when supplied. Invalid model responses leave telemetry available but forecasts
unavailable. Forecasts and primary current metrics are hidden when their inputs
are stale; persisted history and raw/event exports remain accessible.

Probabilities are model estimates, not verified real-world accuracy. The deployed
metadata contains no training-feature ranges or distribution reference. Therefore
no numerical out-of-distribution boundaries are invented, and no claim of
in-distribution reliability is made. A calibrated warning requires verified
training ranges/provenance plus real hardware validation. The admin forecast
explains this limitation; the audience retains its unobtrusive estimate wording.

## Verification scope and remaining physical checks

`tests/test_firmware_service_history.py` extracts the actual C++ service-history,
accepted-exit, and wait bodies and evaluates scenarios as compiler constant
expressions with constexpr qualifiers and I/O stubs. This exercises the algorithm,
including uint32 rollover, without reimplementing it in Python. It is not an
ESP32 runtime, sensor, LCD, or physical service test.

After a separately authorized firmware upload, test on hardware:

1. With no service history, verify 11 queued people show 22.0 minutes and source 0.
2. Accept one exit, then another after 60 seconds: queue decreases on each exit,
   but only one interval exists and source remains 0.
3. Accept another exit after 120 seconds: source becomes 1 and service time is
   1.5 minutes/person, multiplied by the observed remaining queue.
4. Trigger exits one second apart, fully clearing each beam between triggers.
   Counts must decrease, but rapid intervals must not enter measured history.
5. Reach zero queue, trigger an ignored exit, and verify wait zero and unchanged
   accepted exit count. Check baseline/measurement diagnostics in Admin.
6. Leave exits idle for ten minutes: verify fallback and source 0. The next exit
   must only re-anchor timing.
7. Disconnect Wi-Fi/internet with USB attached: verify Admin/Audience, offline
   charts, local recording, evidence pagination and CSV downloads. Unplug USB
   for over five seconds: neither display may show an old forecast as current.
8. Restore connections and verify existing ThingSpeak and Google Sheets syncing;
   no sheet schema, authentication, firmware network architecture, or raw dataset
   changes are part of this stabilization.

Rollover, actual network timing, LCD behavior and service plausibility still need
appropriate device/runtime tests; compiler tests do not establish physical safety.
