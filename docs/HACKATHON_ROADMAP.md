# FactoryPulse BDA Hackathon Roadmap

This document is the implementation and acceptance checklist for the FactoryPulse BDA Hackathon project. Development is local-first with Docker Compose; AWS migration follows successful local integration and performance testing.

## Target architecture

```text
Machine Event Simulator ----\
                             +--> Kafka topics (>= 3 partitions/topic)
Production Event Simulator -/             |
                                  Spark Structured Streaming
                                    |                 |
                             Stream validation     Live windows,
                             deduplication,        enrichment,
                             enrichment,           watermarks
                             watermarks                 |
                                    |              Real-time AI
                                    |              inference
                                    +-------+-----------+
                                            |
                                  Redis hot/live state
                                            |
                         WebSocket/SSE <--> FastAPI
                                            |
                                  React frontend views
                                  /                  \
                         End-user view       Operations view

Kafka / archived events --> Bronze --> Silver --> Gold (Parquet)
                                      Spark batch ETL
                                            |
                                         Airflow
                                            |
                              PostgreSQL analytical serving
                                            |
                                  FastAPI historical APIs

Batch training/analysis --> MLflow model versioning/registry
Real-time inference uses a deployed model/artifact from the model workflow.
```

**Storage responsibilities**
- **Hot store (Redis):** latest machine/production state, active alerts and low-latency dashboard reads.
- **Cold/data-lake store (Parquet):** durable historical raw and curated datasets in Bronze/Silver/Gold layers.
- **Serving/warehouse store (PostgreSQL):** query-ready aggregates and application-facing relational data.
- Kafka is the durable event log and ingestion buffer; it is not a replacement for historical analytical storage.

## Ordered implementation checklist

| # | Workstream | Acceptance criteria | Status |
|---|---|---|---|
| 1 | Event simulator | Generate both machine and production event streams at a configurable target rate; include realistic noise, late events and duplicates. | Code present; runtime rate/late/duplicate proof pending |
| 2 | Kafka ingestion | Publish both event streams to durable Kafka topics; each topic has at least 3 partitions. | Producers and topic bootstrap present; runtime verification pending |
| 3 | Stream ETL | Parse and validate events, deduplicate, enrich with reference data, compute windowed aggregates, and handle late events with event-time watermarks. | Partial: validation, deduplication, watermarks, registry enrichment and selected DLQ paths implemented; malformed JSON DLQ pending |
| 4 | Batch ETL (Bronze/Silver/Gold) | Scheduled batch pipeline, data-quality checks, repeatable outputs and documented schemas. | Scripts/DAG/quality gate present; CSV and runtime execution pending; streaming history not integrated |
| 5 | Hot + cold storage | Redis serves live state with low-latency reads; Parquet data lake stores history. PostgreSQL serves curated/query-ready data where required. | Partial: Redis, Bronze Parquet and idempotent PostgreSQL telemetry sink coded; Gold warehouse loading and runtime proof pending |
| 6 | AI: real-time + batch | Real-time model inference in the pipeline with p95 latency below 500 ms; batch-trained model or analysis is evaluated and versioned (for example, MLflow). | Not complete: synthetic training scaffold only; real-data evaluation, inference and MLflow pending |
| 7 | Two live frontend views | End-user application view and operations dashboard; both receive pushed updates through WebSocket or SSE without manual refresh. | Partial: operations dashboard foundation; end-user view and live runtime proof pending |

## Checkpoints and final gate

| Gate | Required proof | Status |
|---|---|---|
| Checkpoint 1 — architecture + Kafka events | Architecture diagram frozen; simulator publishes events into Kafka topics. | Code present; runtime evidence pending |
| Checkpoint 2 — hot store | Events flow end-to-end into the hot store; offline model scoring is demonstrated. | Code path present; local end-to-end evidence pending; model scoring pending |
| Checkpoint 3 — 1,000 events/s | Full pipeline runs end-to-end at 1,000 events per second. | Not tested |
| Final — 5,000 events/s + recovery | Sustain 5,000 events/s for 10 minutes; end-to-end p95 < 3 seconds; AI p95 < 500 ms; recover from a killed broker or worker without data loss. | Not tested |

## Proof/evidence to collect

For each workstream, retain reproducible evidence:
- configuration and commands used;
- sample event payloads and schema;
- Kafka topic/partition details and consumer offsets;
- Spark query progress, watermark and processing metrics;
- data-quality results and Bronze/Silver/Gold row counts;
- Redis/PostgreSQL verification queries;
- model version, evaluation metrics and inference latency;
- frontend screenshots plus WebSocket/SSE connection and update logs;
- load-test throughput, p50/p95/p99 latency, errors and recovery results.

Do not mark a task complete merely because a service starts. Mark it complete only after its acceptance criteria are demonstrated and evidence is saved.

## Local-first engineering rules

1. Run infrastructure and application services locally with Docker Compose wherever practical.
2. Keep endpoints, credentials, topic names, rates and storage paths configurable through environment variables.
3. Use stable event IDs and event-time timestamps; make sink writes retry-safe/idempotent.
4. Persist Kafka data, Spark checkpoints and storage volumes for restart/recovery tests.
5. Test each component independently, then test the complete event-to-dashboard path.
6. Keep generated datasets, secrets, local .env files, checkpoints and large model artifacts out of Git.
7. Keep AWS-specific configuration separate so the local architecture can later map to managed AWS services.

## AWS migration (after local acceptance)

| Local component | Candidate AWS service |
|---|---|
| Kafka | Amazon MSK |
| Spark streaming and batch | Amazon EMR |
| Parquet Bronze/Silver/Gold lake | Amazon S3 |
| Redis | Amazon ElastiCache for Redis |
| PostgreSQL | Amazon RDS for PostgreSQL |
| Airflow | Amazon MWAA (or an agreed orchestration alternative) |
| FastAPI/container services | Amazon ECS/Fargate or EC2 |
| React static frontend | Amazon S3 + CloudFront |
| Logs and metrics | Amazon CloudWatch |
| Model tracking/registry | MLflow hosted on an agreed AWS-backed deployment |

Validate service limits, networking, IAM, costs, durability and failure semantics during the AWS design phase. Do not assume the local single-broker setup proves production high availability.
