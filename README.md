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
  "schema_version": "1.0",
  "event_id": "EVT-000001",
  "event_time": "2026-12-12T10:30:00Z",
  "timestamp": "2026-12-12T10:30:00Z",
  "machine_id": "M101",
  "plant_id": "P01",
  "temperature_c": 85.5,
  "vibration_mm_s": 7.2,
  "rpm": 1500,
  "current_a": 10.5,
  "pressure_bar": 4.5,
  "health": 91.0,
  "status": "RUNNING"
}
```

The machine telemetry producer and Spark parser use these field names. Production events use `event_id`, `event_time`, `machine_id`, `plant_id`, `event`, `quantity` and `operator_id`. The current simulator does not provide a power-consumption measurement; do not infer it from current_a.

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
The current Compose stack starts Kafka, Redis, PostgreSQL, Spark master/worker, both simulator producers, the Spark streaming job, Airflow, FastAPI and React.

1. Copy `.env.example` to `.env` (PowerShell: `Copy-Item .env.example .env`).
2. Validate and start the stack: `docker compose config -q` then `docker compose up --build -d`.
3. Check service state: `docker compose ps`.
4. Inspect event ingestion and processing: `docker compose logs -f producer-machine producer-production streaming`.
5. Open the dashboard at `http://localhost:5173`, API docs at `http://localhost:8000/docs`, Airflow at `http://localhost:8082` and Spark UI at `http://localhost:8080`.
6. Confirm actual data in Redis, PostgreSQL and Parquet before treating the pipeline as accepted.

The Spark streaming process validates event ranges, applies event-time watermarks and event-ID deduplication, enriches events against the PostgreSQL machine registry, writes unknown machine references and invalid telemetry/production values to the Kafka DLQ, stores Bronze Parquet and Redis live state, and persists telemetry events idempotently into the PostgreSQL `factorypulse_telemetry_events` table. The FastAPI live-metrics endpoint reads this table and falls back to Redis if the PostgreSQL query is unavailable.

The batch DAG currently runs the AI4I 2020 CSV through Bronze, Silver, a Silver quality gate and Gold. The CSV must be placed at `batch/data/raw/ai4i2020.csv` before the DAG can succeed.


## Hackathon grader beacon (optional)

FactoryPulse includes an optional beacon that reports measured pipeline metrics to the hackathon grader every 10 seconds. It is deliberately outside the critical data path: if the grader endpoint is unavailable, FactoryPulse continues processing and the beacon retries on its next interval.

1. Copy `.env.example` to `.env` if you have not already.
2. Set `HACKATHON_PUBLIC_API_KEY` to the Supabase publishable key supplied by the organizers.
3. Set `HACKATHON_BEACON_KEY` to the private beacon key issued for your team. Do not commit this value or share it publicly.
4. Confirm `HACKATHON_HACK_ID=1` and `HACKATHON_TEAM_ID=12` match your assigned team.
5. Start the optional service:

```bash
docker compose --profile grader up --build -d grader-beacon
docker compose logs -f grader-beacon
```

Stop only the beacon with `docker compose stop grader-beacon`. The standard `docker compose up -d` does not start it.

The beacon measures Kafka topic offset rates and Spark-processed/Redis-write counters. Metrics for AI inference, WebSocket clients, Gold rows and data-quality checks remain zero until those components expose real counters; the beacon does not invent benchmark values. See [ops/README.md](ops/README.md) for metric definitions.

## Getting the project on your local machine (collaborators)

Follow these steps if you are a team member joining the project for the first time.

### 1. Accept the GitHub repository invitation
1. The repository owner must add your GitHub username as a collaborator under **Repository → Settings → Collaborators**.
2. Open the invitation notification/email from GitHub and accept it.
3. Sign in to GitHub with the same account that received the invitation.
4. Confirm that you can open the repository page: https://github.com/vaishnavSD/BDA-Hackathon-

### 2. Install the required tools
Install:
- **Git** – to download and manage project changes.
- **Docker Desktop** on Windows/macOS, or Docker Engine with the Docker Compose v2 plugin on Linux.
- **VS Code** or another code editor.

After installing Docker, start Docker Desktop and wait until its engine is running. Verify the tools:

```bash
git --version
docker --version
docker compose version
```

### 3. Clone the repository
Open Terminal, PowerShell, or the VS Code terminal in the directory where you keep your projects. Run:

```bash
git clone https://github.com/vaishnavSD/BDA-Hackathon-.git
cd BDA-Hackathon-
```

If GitHub asks for authentication, sign in through the browser/device flow or use an approved Git credential manager. Do not share passwords or personal access tokens with teammates.

### 4. Create your local environment file
Copy the example configuration:

**Windows PowerShell**
```powershell
Copy-Item .env.example .env
```

**macOS/Linux**
```bash
cp .env.example .env
```

Keep your `.env` file local. It is ignored by Git; never commit it or put real passwords, tokens or AWS credentials in it. The example values are only for local development.

### 5. Start the shared local infrastructure
Make sure Docker Desktop / Docker Engine is running, then execute from the repository root:

```bash
docker compose up -d
docker compose ps
```

The first run downloads the required container images and may take a few minutes. Check service logs if a container is not healthy:

```bash
docker compose logs -f
```

### 6. Open the project in VS Code
From the repository root:

```bash
code .
```

If the `code` command is not available, open VS Code manually and choose **File → Open Folder**, then select the cloned `BDA-Hackathon-` directory.

### 7. Create a feature branch before making changes
Do not develop directly on `main`. Create a branch for your assigned task:

```bash
git switch main
git pull origin main
git switch -c feature/your-task
```

Examples: `feature/kafka`, `feature/spark-streaming`, `feature/ml`, `feature/backend`.

After making changes, commit and push your branch:

```bash
git add .
git commit -m "feat: describe your change"
git push -u origin feature/your-task
```

Then open a Pull Request on GitHub and request a review before merging into `main`.

### 8. Get teammates' latest changes
Before starting new work, update your local main branch:

```bash
git switch main
git pull origin main
```

To bring the latest main changes into your feature branch:

```bash
git switch feature/your-task
git merge main
```

Resolve any merge conflicts, test your changes, and push the branch again.

### 9. Stop Docker when finished
To stop the local containers without deleting their persisted data:

```bash
docker compose down
```

**Warning:** `docker compose down -v` also deletes the local Kafka, Redis and PostgreSQL volumes. Do not use it unless you intentionally want to reset your local development data.

### Collaborator checklist
- [ ] Accepted the GitHub collaborator invitation.
- [ ] Installed Git and Docker with Compose.
- [ ] Cloned the repository.
- [ ] Created a local `.env` file.
- [ ] Started Docker Compose and checked the services.
- [ ] Created a feature branch.
- [ ] Know which folder/module they are responsible for.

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

The repository contains a local Docker Compose application stack, simulator producers, Kafka topic bootstrap, Spark streaming and batch ETL code, Redis live state, PostgreSQL-backed API, Airflow DAG and React dashboard. This is still an integration-stage project: the full stack has not yet been validated on a developer machine, the AI4I CSV is not committed, the ML model is not yet connected to live inference, and the two distinct user/operations views plus performance/recovery acceptance tests remain pending. See [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) for the current gap list and verification status.
