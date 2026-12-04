#!/bin/bash
# Kafka topic creation script for StreamForge
# Run inside the Kafka container

set -e

KAFKA_BROKER="localhost:9092"
TOPICS=(
    "customers:6:customer_id"
    "sellers:6:seller_id"
    "products:6:product_id"
    "orders:6:order_id"
    "order_items:6:order_id"
    "payments:6:order_id"
    "refunds:6:order_id"
    "seller_verification:6:seller_id"
    "dead_letter:6:key"
)

echo "Creating Kafka topics with justified partition keys..."
echo "Partition key rationale documented in docs/DECISIONS.md"

for topic_config in "${TOPICS[@]}"; do
    IFS=':' read -r topic partitions key <<< "$topic_config"

    echo "Creating topic: $topic (partitions=$partitions, key=$key)"

    kafka-topics --create \
        --bootstrap-server $KAFKA_BROKER \
        --topic $topic \
        --partitions $partitions \
        --replication-factor 1 \
        --config retention.ms=604800000 \
        --config segment.bytes=1073741824 \
        --config cleanup.policy=delete \
        --if-not-exists
done

echo ""
echo "Listing all topics:"
kafka-topics --list --bootstrap-server $KAFKA_BROKER

echo ""
echo "Topic details:"
for topic_config in "${TOPICS[@]}"; do
    IFS=':' read -r topic partitions key <<< "$topic_config"
    echo "--- $topic ---"
    kafka-topics --describe --bootstrap-server $KAFKA_BROKER --topic $topic
done

echo ""
echo "✅ All topics created successfully"