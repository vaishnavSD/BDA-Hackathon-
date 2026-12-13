# Local Docker Environment

Docker Compose provides a consistent local development environment for the FactoryPulse team. It currently starts Kafka, Redis, PostgreSQL, and a small Spark master/worker setup.

## Prerequisites

- Docker Desktop with Docker Compose v2, or Docker Engine with the Compose plugin.
- Git.
- At least 8 GB RAM available to Docker is recommended for running the full stack; increase it if your machine can.
- Ports 9092, 6379, 5432, 7077, 8080 and 8081 should be available.

## First-time setup

From the repository root:

```bash
cp .env.example .env
docker compose config
docker compose up -d
docker compose ps
```

On Windows PowerShell, copy the environment template with:

```powershell
Copy-Item .env.example .env
docker compose up -d
docker compose ps
```

## Service endpoints

| Service | Host endpoint | Container-to-container endpoint |
|---|---|---|
| Kafka | localhost:9092 | kafka:9092 |
| Redis | localhost:6379 | redis:6379 |
| PostgreSQL | localhost:5432 | postgres:5432 |
| Spark master | spark://localhost:7077 | spark://spark-master:7077 |
| Spark master UI | http://localhost:8080 | http://spark-master:8080 |
| Spark worker UI | http://localhost:8081 | http://spark-worker:8081 |

Use `localhost` when a program runs directly on your computer. Use Compose service names such as `kafka`, `redis` and `postgres` when a program runs inside this Compose network.

## Useful commands

```bash
# Start services in background
docker compose up -d

# View service status
docker compose ps

# Follow logs
docker compose logs -f
docker compose logs -f kafka

# Stop containers but keep persisted data
docker compose down

# Stop containers and DELETE local Kafka, Redis and PostgreSQL data
docker compose down -v
```

## Kafka quick check

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Create a development topic with three partitions:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic machine-telemetry --partitions 3 --replication-factor 1
```

## Application endpoints

| Application | URL |
|---|---|
| React dashboard | http://localhost:5173 |
| FastAPI OpenAPI | http://localhost:8000/docs |
| FastAPI health | http://localhost:8000/health |
| Airflow | http://localhost:8082 |
| Spark master UI | http://localhost:8080 |

## Notes and limitations

- This is a **local development profile**, not a production deployment.
- Kafka runs as a single KRaft broker with replication factor 1. It is suitable for local integration, not broker-failure or high-availability demonstrations.
- The Spark setup is a local standalone cluster with one worker. It is for development and functional testing, not a performance benchmark.
- Compose also builds and starts both simulator producers, the Spark streaming job, Airflow, FastAPI and the React frontend. The streaming job waits for the backend health check so PostgreSQL migrations and the demo machine registry are ready before reference enrichment begins.
- Default PostgreSQL credentials are for local development only. Do not reuse them in AWS or production.
- The `.env` file is ignored by Git. Never commit passwords, tokens, AWS keys or other secrets.
- If a port is already in use, change its corresponding external port in `.env`.
- If Docker runs out of memory, reduce Spark worker memory/cores or increase Docker Desktop's memory allocation.
