"""
===========================================================
Kafka Producer - Data Ingestion Service
===========================================================
Reads the customer spending CSV dataset and publishes each
record as a JSON message to the Kafka topic for downstream
processing. Implements batch ingestion with retry logic,
data validation, and comprehensive logging.

Reliability: Retry logic, message acknowledgments
Governance:  Data validation, ingestion logging, audit trail
===========================================================
"""

import os
import sys
import csv
import json
import time
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ---- Logging Configuration ----
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("KafkaProducer")

# ---- Configuration from Environment ----
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC_RAW", "customer_spending_raw")
BATCH_SIZE = int(os.environ.get("INGESTION_BATCH_SIZE", "10000"))
CSV_FILE = os.environ.get("CSV_FILE", "/data/customer_spending_1M_2018_2025.csv")
RECORD_LIMIT = int(os.environ.get("INGESTION_LIMIT", "0"))  # 0 = no limit
MAX_RETRIES = 3
RETRY_DELAY = 5  # seconds


def validate_record(record):
    """
    Validates a single data record before ingestion.
    Checks for required fields and basic data type compliance.
    
    Args:
        record (dict): A single CSV row as a dictionary.
        
    Returns:
        tuple: (is_valid: bool, cleaned_record: dict, issues: list)
    """
    issues = []
    cleaned = record.copy()

    # Check required fields exist
    required_fields = ["Transaction_ID", "Transaction_date"]
    for field in required_fields:
        if field not in cleaned or not cleaned[field]:
            issues.append(f"Missing required field: {field}")
            return False, cleaned, issues

    # Validate Transaction_ID is numeric
    try:
        cleaned["Transaction_ID"] = int(cleaned["Transaction_ID"])
    except (ValueError, TypeError):
        issues.append(f"Invalid Transaction_ID: {cleaned.get('Transaction_ID')}")
        return False, cleaned, issues

    # Validate and parse Transaction_date
    try:
        dt = datetime.fromisoformat(cleaned["Transaction_date"])
        cleaned["Transaction_date"] = dt.isoformat()
    except (ValueError, TypeError):
        issues.append(f"Invalid date: {cleaned.get('Transaction_date')}")
        return False, cleaned, issues

    # Validate numeric fields (allow empty/missing)
    numeric_fields = {"Age": int, "Amount_spent": float, "Referral": int}
    for field, dtype in numeric_fields.items():
        val = cleaned.get(field, "")
        if val == "" or val is None:
            cleaned[field] = None  # Mark as missing
        else:
            try:
                cleaned[field] = dtype(val)
            except (ValueError, TypeError):
                cleaned[field] = None
                issues.append(f"Invalid {field} value: {val}")

    # Validate categorical fields (allow empty)
    categorical_fields = ["Gender", "Marital_status", "State_names",
                          "Segment", "Employees_status", "Payment_method"]
    for field in categorical_fields:
        val = cleaned.get(field, "")
        if val == "" or val is None:
            cleaned[field] = None  # Mark as missing

    return True, cleaned, issues


def create_producer():
    """
    Creates a Kafka producer with retry logic.
    Implements reliability through connection retries and acks.
    
    Returns:
        KafkaProducer: Connected producer instance.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",              # Reliability: wait for all replicas
                retries=3,               # Retry on transient failures
                batch_size=16384,        # 16KB batch size
                linger_ms=10,            # Small delay for batching
                buffer_memory=33554432,  # 32MB buffer
                max_request_size=1048576 # 1MB max request
            )
            logger.info(f"Kafka producer connected to {KAFKA_BROKER}")
            return producer
        except NoBrokersAvailable:
            logger.warning(
                f"Attempt {attempt}/{MAX_RETRIES}: Kafka not available, "
                f"retrying in {RETRY_DELAY}s..."
            )
            time.sleep(RETRY_DELAY)
    
    logger.error("Failed to connect to Kafka after all retries")
    sys.exit(1)


def ingest_data():
    """
    Main ingestion function. Reads CSV, validates records,
    and publishes to Kafka in batches.
    
    Governance: Logs all operations, tracks valid/invalid records.
    """
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("BATCH INGESTION STARTED")
    logger.info(f"Source: {CSV_FILE}")
    logger.info(f"Kafka Topic: {KAFKA_TOPIC}")
    logger.info(f"Batch Size: {BATCH_SIZE}")
    logger.info(f"Record Limit: {'None' if RECORD_LIMIT == 0 else RECORD_LIMIT}")
    logger.info("=" * 60)

    # Wait for CSV file to be available
    while not os.path.exists(CSV_FILE):
        logger.info(f"Waiting for data file: {CSV_FILE}")
        time.sleep(5)

    producer = create_producer()

    total_sent = 0
    total_invalid = 0
    total_errors = 0
    batch_count = 0

    try:
        with open(CSV_FILE, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            batch = []

            for row_num, row in enumerate(reader, start=1):
                # Check record limit
                if RECORD_LIMIT > 0 and row_num > RECORD_LIMIT:
                    break

                # Validate record
                is_valid, cleaned_record, issues = validate_record(row)

                if not is_valid:
                    total_invalid += 1
                    if total_invalid <= 10:  # Log first 10 invalid records
                        logger.warning(
                            f"Invalid record at row {row_num}: {issues}"
                        )
                    continue

                # Add metadata for governance/audit
                cleaned_record["_ingestion_timestamp"] = datetime.utcnow().isoformat()
                cleaned_record["_source_row"] = row_num
                cleaned_record["_batch_id"] = batch_count

                # Use Transaction_ID as message key for partitioning
                key = str(cleaned_record["Transaction_ID"])

                # Send to Kafka
                try:
                    producer.send(
                        KAFKA_TOPIC,
                        key=key,
                        value=cleaned_record
                    )
                    total_sent += 1
                except KafkaError as e:
                    total_errors += 1
                    logger.error(f"Kafka send error at row {row_num}: {e}")

                # Batch progress logging
                if total_sent % BATCH_SIZE == 0:
                    producer.flush()
                    batch_count += 1
                    elapsed = time.time() - start_time
                    rate = total_sent / elapsed if elapsed > 0 else 0
                    logger.info(
                        f"Batch {batch_count}: {total_sent:,} records sent "
                        f"({rate:.0f} records/sec)"
                    )

        # Final flush
        producer.flush()
        producer.close()

    except Exception as e:
        logger.error(f"Ingestion error: {e}")
        raise

    # ---- Ingestion Summary (Audit Trail) ----
    elapsed = time.time() - start_time
    logger.info("=" * 60)
    logger.info("BATCH INGESTION COMPLETED")
    logger.info(f"Total records sent:    {total_sent:,}")
    logger.info(f"Total invalid records: {total_invalid:,}")
    logger.info(f"Total errors:          {total_errors:,}")
    logger.info(f"Total batches:         {batch_count + 1}")
    logger.info(f"Elapsed time:          {elapsed:.2f} seconds")
    logger.info(f"Throughput:            {total_sent / elapsed:.0f} records/sec")
    logger.info("=" * 60)


if __name__ == "__main__":
    ingest_data()
