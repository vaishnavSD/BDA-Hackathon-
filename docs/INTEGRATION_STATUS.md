# FactoryPulse integration status

Updated: 13 December 2026

This checklist distinguishes code implementation from runtime acceptance. Do not check a box until the acceptance evidence listed in the roadmap has been captured.

## Implemented in code (runtime proof pending)

- [x] Machine and production simulator entry points and Kafka producer modules.
- [x] Kafka topic bootstrap configured for at least three partitions per topic on the local single broker.
- [x] Spark telemetry/production parsing, basic field/range validation, event-ID deduplication and five-minute event-time watermarks.
- [x] PostgreSQL machine-registry enrichment; unknown machine references are routed to the DLQ.
- [x] Invalid numeric telemetry and invalid production quantities are routed to the Kafka DLQ.
- [x] Redis latest-state keys, live Pub/Sub, alert list and production event counters.
- [x] Bronze Parquet output with batch-specific paths to make Spark micro-batch retries overwrite the same batch output.
- [x] Idempotent PostgreSQL telemetry event sink using event_id as the primary key.
- [x] FastAPI live telemetry reads PostgreSQL and falls back to Redis; WebSocket relays Redis Pub/Sub.
- [x] Airflow DAG with Bronze → Silver → Silver quality gate → Gold.
- [x] Backend and streaming contract tests added to GitHub Actions.
- [x] Docker Compose validation added to GitHub Actions.

## Still pending

- [ ] Full local Docker image build and all-container startup test.
- [ ] Runtime proof of both producers publishing to Kafka and Spark consuming both topics.
- [ ] Preserve malformed JSON / records rejected by the initial parse in the DLQ.
- [ ] Runtime proof of PostgreSQL, Redis and Parquet writes plus live WebSocket/dashboard updates.
- [ ] Add the AI4I 2020 CSV at batch/data/raw/ai4i2020.csv and execute the Airflow DAG successfully.
- [ ] Integrate live Bronze Parquet with the historical Silver/Gold ETL.
- [ ] Load Gold historical aggregates into PostgreSQL and expose historical analytics APIs.
- [ ] Train/evaluate a model on real labelled data; add versioned artifact/MLflow and real-time inference.
- [ ] Implement a separate end-user frontend view; replace remaining placeholder KPIs with actual analytics.
- [ ] Implement workforce and safety event domains if they remain in final scope.
- [ ] Run 1,000 events/s and 5,000 events/s acceptance tests and record p50/p95/p99 latency.
- [ ] Test broker/worker restart and verify checkpoint/sink recovery without data loss.
- [ ] Complete AWS architecture, IaC, IAM, network, secrets and cost controls after local acceptance.

## Current limitations

- Local Kafka is a single KRaft broker with replication factor 1; it is not a high-availability setup.
- The batch DAG expects an external AI4I CSV and cannot succeed until it is supplied.
- The training scaffold is not a validated predictive-maintenance model and is not connected to streaming inference.
- CI success verifies static compilation, automated tests and Compose configuration only. It does not prove Docker images build or the complete stack runs.

See [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) for detailed status and local verification commands.
