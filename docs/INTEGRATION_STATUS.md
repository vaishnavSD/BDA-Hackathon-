# FactoryPulse integration status

These are acceptance gates, not claims of completion. Check a box only after reproducible evidence exists.

- [ ] Two configurable noisy streams; duplicate and late event injection.
- [ ] Kafka topics each have >=3 partitions and stable machine-key partitioning.
- [ ] Spark streaming parsing, validation, deduplication, event-time watermarks, late handling, reference enrichment, windows and retry-safe sinks.
- [ ] Redis live state; Parquet Bronze/Silver/Gold history; PostgreSQL serving tables.
- [ ] Scheduled Airflow batch DAG with data-quality gates and repeatable outputs.
- [ ] Versioned ML model; measured inference p95 <500ms.
- [ ] User and operations views receive pushed WebSocket/SSE updates.
- [ ] Checkpoint: 1,000 events/s end-to-end.
- [ ] Final: 5,000 events/s for 10 minutes, end-to-end p95 <3s, AI p95 <500ms.
- [ ] Broker/worker restart recovery without event loss; idempotent sinks.

## Added scaffold
This branch adds a production event generator, topic bootstrap script, unified Spark streaming entrypoint, baseline model-training scaffold, hourly Airflow DAG and Kafka producer load generator. These have not yet been run as a complete system. Spark Kafka connector, application containers, backend Redis/WebSocket integration, PostgreSQL ingestion, reference enrichment, batch DQ, and real labelled model validation remain to be completed.

Capture topic descriptions, Spark progress, Redis keys, DB row counts, Parquet layer counts, model metrics, frontend live logs, load results and recovery logs in reports/evidence. Do not commit large generated data, checkpoints, credentials or model binaries.
