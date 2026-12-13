# FactoryPulse implementation status

Last source review: 13 December 2026
Working branch: `feature/end-to-end-integration`

This document distinguishes code present in the repository from runtime acceptance evidence. A component is not marked complete merely because its files exist.

## Implemented in the branch

- Docker Compose defines Kafka, Redis, PostgreSQL, Spark master/worker, both simulator producers, Spark streaming, Airflow, FastAPI and React.
- Kafka topic bootstrap creates the configured topics with three partitions on the single-node local broker.
- Machine and production simulators publish separate event streams. The machine producer adds stable event IDs/event timestamps and normalizes production quantity for the Spark contract.
- Spark Structured Streaming reads machine telemetry and production events, parses their schemas, applies five-minute event-time watermarks and event-ID deduplication, validates numeric ranges, and routes invalid values to the Kafka DLQ.
- Spark enriches events against the PostgreSQL machine registry. Unknown machine IDs are routed to the DLQ and retained under the local Parquet DLQ path.
- Valid events are written to Bronze Parquet using a batch-specific output path, Redis live state/pub-sub and production counters. Telemetry is also inserted idempotently into PostgreSQL table `factorypulse_telemetry_events` using `event_id` as the primary key.
- FastAPI reads the streaming telemetry table for live metrics and retains Redis fallback behaviour. The WebSocket relays Redis Pub/Sub events.
- The Airflow DAG defines hourly Bronze → Silver → Silver quality gate → Gold processing. An Airflow Dockerfile installs Java and the same PySpark version used by the Spark cluster.
- Backend tests and streaming contract tests are included in CI. Docker Compose configuration validation and sequential application-image builds are included in CI.

## Still incomplete

1. **Runtime acceptance:** the full Docker Compose stack has not been launched and verified as a connected system in this review. Container health, topic delivery, Spark queries, PostgreSQL rows, Redis keys and browser updates still need local evidence.
2. **Raw parse-error DLQ:** malformed JSON or records that fail the initial required-field parse are currently filtered out by the source parser rather than preserved in DLQ. Numeric validation and unknown-machine-reference DLQ paths are implemented.
3. **Historical data availability:** `batch/data/raw/ai4i2020.csv` is not included. Download/place the agreed AI4I 2020 dataset at that exact path before running the Airflow DAG.
4. **Streaming-to-batch integration:** the current batch DAG processes the AI4I CSV. It does not yet compact or curate the live Bronze telemetry/production Parquet into the same Silver/Gold business model.
5. **PostgreSQL warehouse:** Spark telemetry has an idempotent serving table, but Gold historical aggregates are not loaded into PostgreSQL yet.
6. **ML:** the existing training scaffold is not a validated model workflow. Live inference, model evaluation on the real labelled dataset, artifact/version management and MLflow registry integration remain pending.
7. **Frontend:** the current interface is an operations-oriented dashboard. A separate end-user view is not implemented, and several overview KPIs remain placeholders until their API/analytics sources are completed.
8. **Additional event domains:** workforce and safety event producers, schemas and processing are not implemented.
9. **Performance and resilience:** 1,000/5,000 events-per-second tests, p95/p99 latency evidence, and broker/worker restart recovery tests have not been run. The local Kafka broker is single-node with replication factor 1 and is not HA.
10. **AWS:** deployment infrastructure, IAM, networking, secrets, monitoring and cost controls remain out of scope until local acceptance passes.

## CI evidence

- Workflow run for commit `8e041acf` passed all configured steps, including five backend tests and `docker compose config -q`. This predates the latest integration changes.
- A later PR run for commit `3a3b834` compiled successfully but failed one backend telemetry test: the repository had been switched to the new Spark serving table, while the test database still used the legacy ORM table.
- The repository now falls back to the ORM-managed telemetry table when the Spark serving table is absent. The latest workflow has not yet produced a confirmed green run for this compatibility fix, the new streaming tests and Docker image builds.
- Therefore CI is not currently certified green for the latest branch head.

## Local verification sequence

From the repository root after pulling this branch:

```bash
docker compose config -q
docker compose up --build -d
docker compose ps
docker compose logs --tail=150 kafka-init producer-machine producer-production streaming backend airflow
```

Then verify:
- Kafka topics and partition counts.
- `factorypulse_telemetry_events` row count in PostgreSQL.
- Redis keys `factorypulse:telemetry:latest:*`, production counters and alerts.
- Files under `data/bronze/telemetry`, `data/bronze/production` and `data/dlq`.
- FastAPI `/health`, `/api/v1/metrics/live` and `/ws/live`.
- Airflow DAG import and a successful DAG run after the CSV is present.
- Browser dashboard updates while producers are running.

Do not deploy to AWS or describe the system as end-to-end accepted until this evidence is captured.
