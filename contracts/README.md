# FactoryPulse event contracts

All events are UTF-8 JSON. Every event has a globally unique event_id, UTC ISO-8601 event_time, machine_id, plant_id, and schema_version. Kafka message keys are machine IDs.

## Machine telemetry
{"schema_version":"1.0","event_id":"uuid","event_time":"2026-12-13T10:00:00Z","machine_id":"M001","plant_id":"P01","temperature_c":81.2,"vibration_mm_s":3.1,"rpm":1450,"current_a":9.8,"pressure_bar":5.2,"health":92.0,"status":"RUNNING"}

## Production event
{"schema_version":"1.0","event_id":"uuid","event_time":"2026-12-13T10:00:00Z","machine_id":"M001","plant_id":"P01","event":"PRODUCTION","quantity":1,"operator_id":"OP001"}

Topics: machine-telemetry, production-events, machine-alerts, factorypulse-dlq. Create each with at least three partitions. Increment schema_version for breaking changes.
