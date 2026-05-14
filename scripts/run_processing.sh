#!/bin/bash
# Run Spark batch processing only (cleaning + aggregation)
set -e
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "Running Spark batch processing..."

# Run batch processor
docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
    /opt/bitnami/spark/jobs/batch_processor.py

# Run aggregator
docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
    /opt/bitnami/spark/jobs/aggregator.py

echo "Batch processing complete!"
