#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# create_topic.sh
#
# Creates the 'vehicle_sales' Kafka topic inside the running kafka container.
# Run this after `docker compose up` if auto-creation is disabled or you want
# to set explicit partition/replication settings.
# -----------------------------------------------------------------------------

set -euo pipefail

TOPIC="vehicle_sales"
PARTITIONS=3
REPLICATION_FACTOR=1
KAFKA_CONTAINER="kafka"

echo "Creating Kafka topic: ${TOPIC}"

docker exec "${KAFKA_CONTAINER}" \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --if-not-exists \
    --topic "${TOPIC}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}"

echo "Topic '${TOPIC}' is ready."

# Verify
echo ""
echo "Topic details:"
docker exec "${KAFKA_CONTAINER}" \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic "${TOPIC}"
