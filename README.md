# BDA Hackathon – FactoryPulse

FactoryPulse is a real-time industrial monitoring and predictive maintenance platform. It simulates factory machine and production events, ingests them through Apache Kafka, processes live and historical data with Apache Spark, applies machine-learning models, and exposes insights through a web dashboard.

> **Development approach:** Local-first development using Docker and local services. AWS deployment will be added after the end-to-end pipeline is tested locally.

## Project architecture

```text
Factory / Synthetic Event Sources
              |
        Python Simulator
              |
        Kafka Producers
              |
       Apache Kafka Topics
          /          \
         /            \
Spark Structured    Spark Batch
   Streaming          ETL
      |                 |
 Alerts / live       Bronze -> Silver -> Gold
 metrics                 |
      |                Parquet
      |                 |
      +------ Storage --+
              |
      Redis / PostgreSQL
              |
          FastAPI
       REST + WebSocket
              |
        React Frontend

       ML model inference
       supports risk scoring
```

## Repository structure

```text
BDA-Hackathon-/
├── simulator/           # Generate realistic synthetic factory events
├── kafka/               # Kafka topics, producers, consumers and configuration
├── stream_processing/   # Real-time Spark Structured Streaming jobs
├── batch/               # Historical Spark ETL and Bronze-Silver-Gold jobs
├── ml_models/           # Model training, evaluation, artifacts and inference
├── backend/             # FastAPI services, APIs and WebSocket endpoints
├── frontend/            # FactoryPulse web dashboard
├── docker/
│   └── README.md        # Docker setup, service endpoints and commands
├── docker-compose.yml   # Local Kafka, Redis, PostgreSQL and Spark services
├── .env.example         # Shared local configuration template (no real secrets)
├── .dockerignore
├── .gitignore
└── README.md
```

## What belongs in each folder?

### `simulator/` – Factory data generation
Create Python simulators for machine telemetry, production events, workforce activity and safety events. Generate realistic timestamps, machine IDs, normal operating ranges and occasional abnormal/failure scenarios. Keep event schemas consistent with the contracts documented for Kafka.

Suggested contents:
- `machine_simulator.py`
- `production_simulator.py`
- `workforce_simulator.py`
- `safety_simulator.py`
- `config.py`

### `kafka/` – Event ingestion
Maintain Kafka-related setup and integration code. Define topic names, partition strategy, serialization, producer/consumer configuration, retry behaviour and dead-letter handling where required. Keep broker addresses and credentials in environment variables, never in source control.

Suggested contents:
- `topics/` – topic creation scripts/configuration
- `producers/` – simulator-to-Kafka producer code
- `consumers/` – development/test consumers
- `schemas/` – shared event schemas
- `config.py` – environment-based Kafka settings

### `stream_processing/` – Real-time processing
Implement Spark Structured Streaming jobs that read Kafka topics, parse and validate events, handle event timestamps, apply watermarks/windows, calculate live metrics and generate alerts or machine-risk features. Write streaming checkpoints to a configured checkpoint location. Design sink writes to be safe to retry.

Suggested contents:
- `machine_stream.py`
- `production_stream.py`
- `alert_processor.py`
- `schemas.py`
- `checkpoint_config.py`

### `batch/` – Historical ETL
Implement Spark batch jobs for historical files and archived events. Organize processing into:
- **Bronze:** retain ingested/raw records with source and ingestion metadata.
- **Silver:** validate schemas, remove duplicates, handle invalid/missing values and standardize fields.
- **Gold:** produce business-ready aggregates such as machine utilization, downtime, production efficiency and failure frequency.

Use Parquet for analytical datasets. Keep jobs repeatable and document input/output paths.

Suggested contents:
- `bronze_ingestion.py`
- `silver_cleaning.py`
- `gold_analytics.py`
- `run_batch.py`

### `ml_models/` – Machine learning
Store code for predictive maintenance and anomaly detection. Include data preparation, training, evaluation, model versioning and inference utilities. Record evaluation metrics and avoid training/inference data leakage. Streaming applications should call a stable inference interface rather than duplicate model logic.

Suggested contents:
- `train_failure_model.py`
- `evaluate_model.py`
- `anomaly_detection.py`
- `predict.py`
- `artifacts/` – locally generated model artifacts (large artifacts should not be committed without team agreement)

### `backend/` – Application APIs
Build the FastAPI application. Provide endpoints for machine status, live metrics, production summaries, alerts, maintenance predictions and historical analytics. Implement WebSocket endpoints to push updates to the frontend. Keep database/cache access in service modules and validate API inputs/outputs.

Suggested contents:
- `app/main.py`
- `app/routes/`
- `app/services/`
- `app/models/`
- `app/schemas/`
- `app/websocket/`

### `frontend/` – Dashboard
Build the React user interface for factory overview, machine monitoring, production analytics, predictive maintenance and alerts. Consume REST APIs for queries and WebSockets for live updates. Show connection state, timestamps and clear warning/critical states.

Suggested contents:
- `src/components/`
- `src/pages/`
- `src/services/`
- `src/hooks/`
- `src/assets/`

## Event contract

All services should agree on event schemas before parallel development. Machine telemetry should include a unique event ID to support deduplication and reconciliation.

Example machine event:

```json
{
  "event_id": "EVT-000001",
  "machine_id": "M101",
  "event_time": "2026-12-12T10:30:00Z",
  "temperature": 85.5,
  "vibration": 7.2,
  "pressure": 4.5,
  "rpm": 1500,
  "power_consumption": 12.5
}
```

Treat this as an initial contract; changes must be coordinated between simulator, Kafka, Spark, ML and backend contributors.

## Local development with Docker

The project uses Docker Compose so all team members can start the same local infrastructure on Windows, macOS or Linux without installing Kafka, Redis, PostgreSQL or Spark individually.

### Prerequisites
- Git
- Docker Desktop (Windows/macOS) or Docker Engine with the Docker Compose v2 plugin (Linux)
- At least 8 GB RAM available to Docker is recommended for the current Kafka + Spark + Redis + PostgreSQL stack

### Start the local infrastructure

Clone the repository, open a terminal in its root folder, and run:

```bash
cp .env.example .env
docker compose up -d
docker compose ps
```

On Windows PowerShell, use `Copy-Item .env.example .env` instead of `cp`.

The current Compose setup starts:
- **Kafka** – single-node KRaft broker for local event ingestion (3 default topic partitions).
- **Spark** – standalone master and one worker for batch and streaming development.
- **Redis** – local hot-state/cache store.
- **PostgreSQL** – local relational database.

Useful commands:

```bash
docker compose logs -f                 # View all service logs
docker compose logs -f kafka           # View Kafka logs
docker compose down                    # Stop containers; keep data
docker compose down -v                 # Stop containers and delete local persisted data
```

Service URLs, Kafka topic creation, troubleshooting and additional commands are documented in [docker/README.md](docker/README.md).

### Connection addresses

When code runs directly on your computer, use `localhost`:
- Kafka: `localhost:9092`
- Redis: `localhost:6379`
- PostgreSQL: `localhost:5432`
- Spark UI: `http://localhost:8080`

When code runs inside Docker Compose, use service names:
- Kafka: `kafka:9092`
- Redis: `redis:6379`
- PostgreSQL: `postgres:5432`
- Spark master: `spark://spark-master:7077`

### Development workflow
1. Start Docker services using the commands above.
2. Build the simulator and publish sample events to Kafka.
3. Implement Kafka topic configuration and validate messages.
4. Run Spark streaming and batch jobs against the local services.
5. Add ML model training and inference code.
6. Build and run the FastAPI backend and React frontend.
7. Test the complete event-to-dashboard flow.

The simulator, backend and frontend are not containerized yet because their application entry points and dependency manifests are still to be created. Their Dockerfiles and Compose services should be added alongside those implementations.

## Team collaboration

- Work on separate feature branches, for example `feature/simulator`, `feature/kafka`, `feature/spark-streaming`, `feature/batch-etl`, `feature/ml`, `feature/backend` and `feature/frontend`.
- Open pull requests into `main`; review integration changes before merging.
- Coordinate changes to event schemas and shared configuration.
- Keep credentials, local environment files, generated datasets, checkpoints and large model artifacts out of Git.
- Add tests and update documentation with each completed module.

## Planned AWS deployment

After local integration and testing, deploy the same logical components to AWS. The planned mapping is:
- Kafka: Amazon MSK (or a self-managed Kafka setup if direct broker-failure control is required for the demonstration).
- Spark: Amazon EMR.
- Data lake: Amazon S3 with Parquet.
- Cache: Amazon ElastiCache for Redis.
- Relational database: Amazon RDS for PostgreSQL.
- Simulator and API: Amazon EC2 or an appropriate container hosting service.
- Frontend: Amazon S3 and CloudFront.
- Monitoring: Amazon CloudWatch.

AWS resources, networking, IAM permissions, deployment scripts and cost controls will be documented in a later infrastructure phase. Never commit AWS access keys or credentials.

## Current status

This repository currently contains the initial project folders and this structure guide. Implementation files, Docker Compose configuration, environment examples, tests and deployment scripts will be added incrementally by the team.
