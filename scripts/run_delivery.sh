#!/bin/bash
# Run data delivery only (HDFS -> ML-ready output)
set -e
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "Running data delivery..."

docker build -t data-delivery:latest "$PROJECT_DIR/delivery/"

docker run --rm --name data-delivery \
    --network batch-processing-network \
    -e HDFS_WEBHDFS_URL=http://namenode:9870 \
    -e HDFS_AGGREGATED_PATH=/data/aggregated \
    -e OUTPUT_DIR=/output \
    -v "$PROJECT_DIR/output:/output" \
    data-delivery:latest

echo "Delivery complete! Check output/ directory."
