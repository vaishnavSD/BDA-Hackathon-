# Local full-stack runbook

1. Install Docker Desktop with Compose v2 and Git.
2. Clone the repository and change into its root directory.
3. Copy .env.example to .env and set a non-default local PostgreSQL password.
4. Confirm kafka/requirements.txt exists and includes confluent-kafka and jsonschema.
5. Start services: docker compose up --build -d.
6. Inspect startup: docker compose ps; docker compose logs -f kafka-init producer-machine producer-production streaming backend frontend.
7. Open API docs at http://localhost:8000/docs, health at http://localhost:8000/health, frontend at http://localhost:5173, Spark UI at http://localhost:8080.
8. Verify topic partitions with docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe.
9. Verify Redis events with docker compose exec redis redis-cli --scan --pattern 'factorypulse:*'.
10. Stop with docker compose down. Keep volumes for persisted local data; use docker compose down -v only when intentionally deleting all local data.

Important: the existing backend Alembic migrations must be applied before database-backed endpoints work. The AI4I CSV must be placed at batch/data/raw/ai4i2020.csv before running batch jobs. This Compose profile is a local development setup, not a production security configuration. Kafka is single-broker and replication factor 1; it cannot demonstrate broker high availability. Streaming outputs and load/recovery targets still require end-to-end validation.
