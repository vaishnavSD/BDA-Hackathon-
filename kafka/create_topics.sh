#!/usr/bin/env bash
set -euo pipefail
BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-3}"
REPLICATION="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
for topic in machine-telemetry production-events machine-alerts factorypulse-dlq; do
  kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --create --if-not-exists --topic "$topic" --partitions "$PARTITIONS" --replication-factor "$REPLICATION"
done
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --describe
