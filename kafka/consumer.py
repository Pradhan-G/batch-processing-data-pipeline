"""
===========================================================
Kafka Consumer - HDFS Writer Service
===========================================================
Consumes validated records from the Kafka topic and writes
them as structured Parquet files to HDFS, partitioned by
year and month for efficient batch processing.

Reliability: Offset management, batch writes, error handling
Governance:  Data partitioning, write logging, checksums
===========================================================
"""

import os
import sys
import json
import time
import logging
import hashlib
from datetime import datetime
from io import BytesIO

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import requests

# ---- Logging Configuration ----
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("KafkaConsumer")

# ---- Configuration ----
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC_RAW", "customer_spending_raw")
KAFKA_GROUP = os.environ.get("KAFKA_GROUP_ID", "hdfs-writer-group")
HDFS_NAMENODE = os.environ.get("HDFS_WEBHDFS_URL", "http://namenode:9870")
HDFS_RAW_PATH = os.environ.get("HDFS_RAW_PATH", "/data/raw")
BATCH_SIZE = int(os.environ.get("CONSUMER_BATCH_SIZE", "5000"))
CONSUMER_TIMEOUT_MS = int(os.environ.get("CONSUMER_TIMEOUT_MS", "30000"))
MAX_RETRIES = 5
RETRY_DELAY = 5


def wait_for_hdfs():
    """Wait for HDFS NameNode to become available."""
    for attempt in range(1, MAX_RETRIES * 2 + 1):
        try:
            resp = requests.get(f"{HDFS_NAMENODE}/webhdfs/v1/?op=LISTSTATUS", timeout=5)
            if resp.status_code == 200:
                logger.info("HDFS NameNode is available")
                return True
        except requests.ConnectionError:
            pass
        logger.info(f"Waiting for HDFS NameNode... attempt {attempt}")
        time.sleep(RETRY_DELAY)
    
    logger.error("HDFS NameNode not available after retries")
    return False


def create_hdfs_directory(path):
    """Create a directory in HDFS via WebHDFS REST API."""
    url = f"{HDFS_NAMENODE}/webhdfs/v1{path}?op=MKDIRS&user.name=root"
    try:
        resp = requests.put(url, timeout=10)
        if resp.status_code == 200:
            logger.info(f"HDFS directory created/exists: {path}")
            return True
        else:
            logger.warning(f"HDFS mkdir response {resp.status_code}: {resp.text}")
            return False
    except requests.RequestException as e:
        logger.error(f"HDFS mkdir error: {e}")
        return False


def write_parquet_to_hdfs(df, hdfs_path):
    """
    Write a Pandas DataFrame as Parquet to HDFS via WebHDFS.
    
    Args:
        df: pandas DataFrame to write
        hdfs_path: destination path in HDFS
    
    Returns:
        bool: True if write succeeded
    """
    try:
        # Convert DataFrame to Parquet bytes
        table = pa.Table.from_pandas(df)
        buf = BytesIO()
        pq.write_table(table, buf)
        parquet_bytes = buf.getvalue()

        # Step 1: Create file (get redirect URL)
        create_url = (
            f"{HDFS_NAMENODE}/webhdfs/v1{hdfs_path}"
            f"?op=CREATE&overwrite=true&user.name=root"
        )
        resp = requests.put(create_url, allow_redirects=False, timeout=10)

        if resp.status_code == 307:
            # Step 2: Follow redirect and write data
            redirect_url = resp.headers["Location"]
            write_resp = requests.put(
                redirect_url,
                data=parquet_bytes,
                headers={"Content-Type": "application/octet-stream"},
                timeout=60
            )
            if write_resp.status_code == 201:
                checksum = hashlib.md5(parquet_bytes).hexdigest()
                logger.info(
                    f"Written {len(df)} records to HDFS: {hdfs_path} "
                    f"(size: {len(parquet_bytes):,} bytes, md5: {checksum[:8]})"
                )
                return True
            else:
                logger.error(f"HDFS write error {write_resp.status_code}: {write_resp.text}")
        else:
            logger.error(f"HDFS create error {resp.status_code}: {resp.text}")

    except Exception as e:
        logger.error(f"Error writing to HDFS: {e}")

    return False


def create_consumer():
    """Create Kafka consumer with retry logic."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                group_id=KAFKA_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
                max_poll_records=500,
            )
            logger.info(f"Kafka consumer connected, group: {KAFKA_GROUP}")
            return consumer
        except NoBrokersAvailable:
            logger.warning(
                f"Attempt {attempt}/{MAX_RETRIES}: Kafka not available, "
                f"retrying in {RETRY_DELAY}s..."
            )
            time.sleep(RETRY_DELAY)
    
    logger.error("Failed to connect to Kafka after all retries")
    sys.exit(1)


def consume_and_store():
    """
    Main consumer loop. Reads messages from Kafka, batches them,
    and writes partitioned Parquet files to HDFS.
    """
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("KAFKA CONSUMER STARTED - HDFS WRITER")
    logger.info(f"Topic: {KAFKA_TOPIC}")
    logger.info(f"HDFS Path: {HDFS_RAW_PATH}")
    logger.info(f"Batch Size: {BATCH_SIZE}")
    logger.info("=" * 60)

    # Wait for HDFS
    if not wait_for_hdfs():
        sys.exit(1)

    # Create base directories
    create_hdfs_directory(HDFS_RAW_PATH)

    consumer = create_consumer()

    records = []
    total_written = 0
    file_count = 0

    try:
        for message in consumer:
            record = message.value
            records.append(record)

            if len(records) >= BATCH_SIZE:
                df = pd.DataFrame(records)

                # Partition by year and month from Transaction_date
                if "Transaction_date" in df.columns:
                    df["_year"] = pd.to_datetime(
                        df["Transaction_date"], errors="coerce"
                    ).dt.year
                    df["_month"] = pd.to_datetime(
                        df["Transaction_date"], errors="coerce"
                    ).dt.month

                    # Write partitioned files
                    for (year, month), group in df.groupby(["_year", "_month"]):
                        if pd.isna(year) or pd.isna(month):
                            continue

                        year = int(year)
                        month = int(month)
                        partition_path = f"{HDFS_RAW_PATH}/year={year}/month={month:02d}"
                        create_hdfs_directory(partition_path)

                        # Drop partition columns before writing
                        write_df = group.drop(columns=["_year", "_month"])
                        file_name = f"batch_{file_count:04d}_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.parquet"
                        hdfs_file_path = f"{partition_path}/{file_name}"

                        if write_parquet_to_hdfs(write_df, hdfs_file_path):
                            total_written += len(write_df)
                            file_count += 1
                else:
                    # Fallback: write without partitioning
                    file_name = f"batch_{file_count:04d}.parquet"
                    hdfs_file_path = f"{HDFS_RAW_PATH}/{file_name}"
                    if write_parquet_to_hdfs(df, hdfs_file_path):
                        total_written += len(df)
                        file_count += 1

                records = []
                elapsed = time.time() - start_time
                logger.info(
                    f"Progress: {total_written:,} records written to HDFS "
                    f"({elapsed:.1f}s elapsed)"
                )

    except Exception as e:
        logger.error(f"Consumer error: {e}")
    finally:
        # Write remaining records
        if records:
            df = pd.DataFrame(records)
            if "Transaction_date" in df.columns:
                df["_year"] = pd.to_datetime(
                    df["Transaction_date"], errors="coerce"
                ).dt.year
                df["_month"] = pd.to_datetime(
                    df["Transaction_date"], errors="coerce"
                ).dt.month

                for (year, month), group in df.groupby(["_year", "_month"]):
                    if pd.isna(year) or pd.isna(month):
                        continue
                    year, month = int(year), int(month)
                    partition_path = f"{HDFS_RAW_PATH}/year={year}/month={month:02d}"
                    create_hdfs_directory(partition_path)
                    write_df = group.drop(columns=["_year", "_month"])
                    file_name = f"batch_{file_count:04d}_final.parquet"
                    if write_parquet_to_hdfs(write_df, f"{partition_path}/{file_name}"):
                        total_written += len(write_df)
                        file_count += 1
            else:
                file_name = f"batch_{file_count:04d}_final.parquet"
                if write_parquet_to_hdfs(df, f"{HDFS_RAW_PATH}/{file_name}"):
                    total_written += len(df)

        consumer.close()

    # ---- Summary ----
    elapsed = time.time() - start_time
    logger.info("=" * 60)
    logger.info("KAFKA CONSUMER COMPLETED")
    logger.info(f"Total records written to HDFS: {total_written:,}")
    logger.info(f"Total Parquet files created:   {file_count}")
    logger.info(f"Elapsed time:                  {elapsed:.2f} seconds")
    logger.info("=" * 60)


if __name__ == "__main__":
    consume_and_store()
