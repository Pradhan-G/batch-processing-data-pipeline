#!/bin/bash
# ===========================================================
# Full Pipeline Runner - Batch Processing Data Architecture
# ===========================================================
# Orchestrates the complete data pipeline:
# 1. Start infrastructure services (Kafka, HDFS, Spark)
# 2. Wait for services to be healthy
# 3. Create Kafka topics
# 4. Run data ingestion (Producer -> Kafka -> Consumer -> HDFS)
# 5. Run batch processing (Spark cleaning + aggregation)
# 6. Run data delivery (HDFS -> ML-ready output)
# ===========================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "============================================================"
echo " BATCH PROCESSING PIPELINE - FULL EXECUTION"
echo " Started at: $(date)"
echo "============================================================"

# ---- Step 1: Start Infrastructure ----
echo ""
echo "[Step 1/6] Starting infrastructure services..."
cd "$PROJECT_DIR"
docker compose up -d kafka namenode datanode spark-master spark-worker

# ---- Step 2: Wait for Services ----
echo ""
echo "[Step 2/6] Waiting for services to be healthy..."

# Wait for Kafka
echo "  Waiting for Kafka..."
for i in $(seq 1 30); do
    if docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
        echo "  Kafka is ready!"
        break
    fi
    if [ $i -eq 30 ]; then
        echo "  ERROR: Kafka failed to start"
        exit 1
    fi
    sleep 5
done

# Wait for HDFS NameNode
echo "  Waiting for HDFS NameNode..."
for i in $(seq 1 30); do
    if curl -sf http://localhost:9870/ > /dev/null 2>&1; then
        echo "  HDFS NameNode is ready!"
        break
    fi
    if [ $i -eq 30 ]; then
        echo "  ERROR: HDFS NameNode failed to start"
        exit 1
    fi
    sleep 5
done

# Wait for HDFS to leave safe mode
echo "  Waiting for HDFS to leave safe mode..."
sleep 15

# ---- Step 3: Create Kafka Topics ----
echo ""
echo "[Step 3/6] Creating Kafka topics..."
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --create \
    --topic customer_spending_raw \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo "  Topic 'customer_spending_raw' created"

# Create HDFS directories
echo "  Creating HDFS directories..."
docker exec namenode hdfs dfs -mkdir -p /data/raw
docker exec namenode hdfs dfs -mkdir -p /data/processed
docker exec namenode hdfs dfs -mkdir -p /data/aggregated
echo "  HDFS directories created"

# ---- Step 4: Run Data Ingestion ----
echo ""
echo "[Step 4/6] Running data ingestion..."
echo "  Building Kafka producer image..."
docker build -t kafka-producer:latest "$PROJECT_DIR/kafka/"

echo "  Starting Kafka Producer..."
docker run --rm \
    --name kafka-producer \
    --network batch-processing-network \
    -v "$PROJECT_DIR/customer_spending_1M_2018_2025.csv:/data/customer_spending_1M_2018_2025.csv:ro" \
    -e KAFKA_BROKER=kafka:9092 \
    -e KAFKA_TOPIC_RAW=customer_spending_raw \
    -e INGESTION_BATCH_SIZE=10000 \
    -e INGESTION_LIMIT=${INGESTION_LIMIT:-0} \
    kafka-producer:latest \
    python producer.py

echo "  Starting Kafka Consumer (HDFS Writer)..."
docker run --rm \
    --name kafka-consumer \
    --network batch-processing-network \
    -e KAFKA_BROKER=kafka:9092 \
    -e KAFKA_TOPIC_RAW=customer_spending_raw \
    -e HDFS_WEBHDFS_URL=http://namenode:9870 \
    -e HDFS_RAW_PATH=/data/raw \
    -e CONSUMER_BATCH_SIZE=5000 \
    -e CONSUMER_TIMEOUT_MS=30000 \
    kafka-producer:latest \
    python consumer.py

echo "  Data ingestion complete!"

# Verify HDFS raw data
echo "  Verifying HDFS raw data..."
docker exec namenode hdfs dfs -ls -R /data/raw/ | head -20

# ---- Step 5: Run Batch Processing ----
echo ""
echo "[Step 5/6] Running Spark batch processing..."

echo "  Running data cleaning and feature engineering..."
docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
    /opt/bitnami/spark/jobs/batch_processor.py

echo "  Running quarterly aggregation..."
docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
    /opt/bitnami/spark/jobs/aggregator.py

echo "  Batch processing complete!"

# Verify processed data
echo "  Verifying processed data..."
docker exec namenode hdfs dfs -ls /data/processed/ | head -10
echo "  Verifying aggregated data..."
docker exec namenode hdfs dfs -ls /data/aggregated/ | head -10

# ---- Step 6: Run Data Delivery ----
echo ""
echo "[Step 6/6] Running data delivery..."
docker build -t data-delivery:latest "$PROJECT_DIR/delivery/"

docker run --rm \
    --name data-delivery \
    --network batch-processing-network \
    -e HDFS_WEBHDFS_URL=http://namenode:9870 \
    -e HDFS_AGGREGATED_PATH=/data/aggregated \
    -e OUTPUT_DIR=/output \
    -v "$PROJECT_DIR/output:/output" \
    data-delivery:latest

echo "  Data delivery complete!"

# ---- Final Summary ----
echo ""
echo "============================================================"
echo " PIPELINE EXECUTION COMPLETED"
echo " Finished at: $(date)"
echo "============================================================"
echo ""
echo " Services running:"
docker compose ps
echo ""
echo " HDFS Data Summary:"
docker exec namenode hdfs dfs -du -h /data/
echo ""
echo " Output files:"
ls -la "$PROJECT_DIR/output/" 2>/dev/null || echo "  (check output directory)"
echo ""
echo " Web UIs:"
echo "   HDFS NameNode: http://localhost:9870"
echo "   Spark Master:  http://localhost:8081"
echo "============================================================"
