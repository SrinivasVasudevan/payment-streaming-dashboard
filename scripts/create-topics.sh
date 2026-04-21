#!/usr/bin/env bash
set -e

# Compose default: KAFKA_CONTAINER=kafka
# Terraform:      KAFKA_CONTAINER=kafka-tf
KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
# Inside the broker container, PLAINTEXT_HOST listens on 9092 for both stacks.
BOOTSTRAP="${KAFKA_BOOTSTRAP_IN_CONTAINER:-localhost:9092}"

docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists \
  --topic raw-payments \
  --bootstrap-server "$BOOTSTRAP" \
  --partitions 1 \
  --replication-factor 1

docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists \
  --topic processed-payments \
  --bootstrap-server "$BOOTSTRAP" \
  --partitions 1 \
  --replication-factor 1

docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server "$BOOTSTRAP"
