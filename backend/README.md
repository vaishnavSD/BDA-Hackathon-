# FactoryPulse backend

## Local setup

From the repository root, create the local `.env` using the root `.env.example` if it does not already exist. Then run:

```bash
cd backend
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
pip install -r requirements.txt
```

Configure `DATABASE_URL` with the PostgreSQL connection string and `REDIS_URL` if Redis health checks are required. The app reads these from process environment variables or the repository-root `.env` file. Do not commit credentials.

## Database schema

The initial Alembic migration creates `machines` and `machine_telemetry` tables from the documented telemetry fields. It is additive and does not delete existing records. Migrations do not run automatically at application startup. Review the configured database URL and back up any database that contains important data before applying:

```bash
cd backend
alembic upgrade head
```

Run the API after the schema is applied:

```bash
uvicorn app.main:app --reload
```

API documentation is at `http://localhost:8000/docs`.

## Optional hackathon beacon

Set `HACK_BEACON_API_KEY` and `HACK_BEACON_KEY` in the repository-root `.env` to enable the backend's 10-second heartbeat. The API key and team beacon key are not stored in source control. Throughput, processed counts, Redis writes, active WebSocket clients and end-to-end latency are read from runtime counters. Gold rows and quality-check counts are updated by the batch DAG. AI metrics remain zero until a real inference path is connected. The `lag` field is an estimate based on delivered minus processed event totals, not Kafka consumer-group offset lag.

## Implemented endpoints

- `GET /health` — API, PostgreSQL and Redis health.
- `GET /api/v1/machines?limit=100` — machine registry, ordered by machine ID.
- `GET /api/v1/machines/{machine_id}` — machine lookup; returns 404 when absent.
- `GET /api/v1/metrics/live?machine_id=...&start_time=...&end_time=...&limit=100` — stored telemetry, newest first.
- `GET /api/v1/analytics/production`, `GET /api/v1/alerts`, and `GET /api/v1/predictions` remain unavailable until the team agrees on those data contracts. They do not generate mock data.

The API reads the documented `event_id`, `machine_id`, `event_time`, `temperature`, `vibration`, `pressure`, `rpm`, and `power_consumption` fields. No endpoint fabricates or inserts production records. A producer or ingestion path must populate the database before machine and telemetry reads return data.

## Tests

Install the development requirements and run the API tests:

```bash
pip install -r requirements-dev.txt
pytest
```

The tests use an isolated in-memory SQLite database and clearly labeled test fixtures; they do not connect to or alter PostgreSQL data.
