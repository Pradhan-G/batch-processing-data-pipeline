#!/bin/bash
# Run data ingestion only (Kafka Producer + Consumer)
set -e
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "Running data ingestion..."

# Build image
docker build -t kafka-producer:latest "$PROJECT_DIR/kafka/"

# Run producer
docker run --rm --name kafka-producer \
    --network batch-processing-network \
    -v "$PROJECT_DIR/customer_spending_1M_2018_2025.csv:/data/customer_spending_1M_2018_2025.csv:ro" \
    -e KAFKA_BROKER=kafka:9092 \
    -e KAFKA_TOPIC_RAW=customer_spending_raw \
    -e INGESTION_BATCH_SIZE=10000 \
    -e INGESTION_LIMIT=${INGESTION_LIMIT:-0} \
    kafka-producer:latest python producer.py

# Run consumer
docker run --rm --name kafka-consumer \
    --network batch-processing-network \
    -e KAFKA_BROKER=kafka:9092 \
    -e KAFKA_TOPIC_RAW=customer_spending_raw \
    -e HDFS_WEBHDFS_URL=http://namenode:9870 \
    -e HDFS_RAW_PATH=/data/raw \
    -e CONSUMER_TIMEOUT_MS=30000 \
    kafka-producer:latest python consumer.py

echo "Ingestion complete!"
