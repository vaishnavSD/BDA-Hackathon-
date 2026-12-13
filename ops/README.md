# Hackathon grader beacon

The optional `grader-beacon` Compose service reports FactoryPulse measurements to the hackathon Supabase grader every 10 seconds.

## Configure

Copy `.env.example` to `.env`, then set:

- `HACKATHON_BEACON_ENABLED=true`
- `HACKATHON_PUBLIC_API_KEY` (the Supabase publishable key supplied by the organizers)
- `HACKATHON_BEACON_KEY` (your team's private beacon key; never commit it)
- `HACKATHON_HACK_ID` and `HACKATHON_TEAM_ID`

Start the service with `docker compose up -d grader-beacon`. Check logs with `docker compose logs -f grader-beacon`.

The service measures Kafka end offsets and Redis counters. Simulator EPS is based on the machine-telemetry topic offset delta; Kafka EPS is based on the combined offsets of machine-telemetry and production-events; stream EPS and processed total are based on events that Spark successfully publishes into Redis live state. Lag is the difference between those cumulative Kafka offsets and the Spark processed counter.

AI inference, WebSocket client count, Gold rows, and DQ counters are reported as zero until those components expose real measurements. No sample or hard-coded performance claims are sent. Beacon failures are logged and retried without stopping FactoryPulse.
