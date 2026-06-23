#!/bin/bash
set -e

BOOTSTRAP="kafka:19092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

create_topic() {
  local topic=$1
  local partitions=$2
  local retention_ms=$3

  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config retention.ms="$retention_ms" \
    --config cleanup.policy=delete \
    --config compression.type=lz4
}

echo "Creating Kafka topics..."

create_topic "eshop.order.created.v1" 6 604800000
create_topic "eshop.payment.completed.v1" 6 604800000
create_topic "mlm.member.activated.v1" 3 2592000000
create_topic "mlm.commission.calculated.v1" 6 2592000000
create_topic "eshop.order.created.v1.retry" 3 86400000
create_topic "eshop.order.created.v1.dlq" 1 2592000000

echo "Topics created successfully."
"$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --list
