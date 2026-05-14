"""
===========================================================
Data Delivery Service - ML-Ready Output Generator
===========================================================
Reads aggregated data from HDFS and exports it in formats
suitable for machine learning applications. Generates data
quality reports and metadata documentation.

Governance: Data lineage, quality reports, metadata tracking
===========================================================
"""

import os
import sys
import json
import time
import logging
from datetime import datetime
from io import BytesIO

import pandas as pd
import pyarrow.parquet as pq
import requests

# ---- Logging Configuration ----
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("DeliveryService")

# ---- Configuration ----
HDFS_NAMENODE = os.environ.get("HDFS_WEBHDFS_URL", "http://namenode:9870")
HDFS_AGGREGATED_PATH = os.environ.get("HDFS_AGGREGATED_PATH", "/data/aggregated")
HDFS_PROCESSED_PATH = os.environ.get("HDFS_PROCESSED_PATH", "/data/processed")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")
MAX_RETRIES = 5
RETRY_DELAY = 5

# Aggregation datasets to export
AGGREGATION_DATASETS = [
    "by_state_quarter",
    "by_segment",
    "by_demographics",
    "by_payment_method",
    "overall_summary",
]


def wait_for_hdfs():
    """Wait for HDFS NameNode to become available."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(f"{HDFS_NAMENODE}/webhdfs/v1/?op=LISTSTATUS", timeout=5)
            if resp.status_code == 200:
                logger.info("HDFS NameNode is available")
                return True
        except requests.ConnectionError:
            pass
        logger.info(f"Waiting for HDFS... attempt {attempt}")
        time.sleep(RETRY_DELAY)
    return False


def list_hdfs_files(path):
    """List files in an HDFS directory via WebHDFS."""
    url = f"{HDFS_NAMENODE}/webhdfs/v1{path}?op=LISTSTATUS&user.name=root"
    try:
        resp = requests.get(url, timeout=10)
        if resp.status_code == 200:
            data = resp.json()
            files = data.get("FileStatuses", {}).get("FileStatus", [])
            return [
                f"{path}/{f['pathSuffix']}"
                for f in files
                if f["type"] == "FILE" and f["pathSuffix"].endswith(".parquet")
            ]
    except Exception as e:
        logger.error(f"Error listing HDFS files at {path}: {e}")
    return []


def read_parquet_from_hdfs(file_path):
    """Read a single Parquet file from HDFS via WebHDFS."""
    url = (
        f"{HDFS_NAMENODE}/webhdfs/v1{file_path}"
        f"?op=OPEN&user.name=root"
    )
    try:
        resp = requests.get(url, timeout=60)
        if resp.status_code == 200:
            buf = BytesIO(resp.content)
            table = pq.read_table(buf)
            return table.to_pandas()
    except Exception as e:
        logger.error(f"Error reading {file_path}: {e}")
    return None


def read_aggregation_from_hdfs(dataset_name):
    """
    Reads all Parquet files for a given aggregation dataset from HDFS.
    Handles partitioned data by recursively discovering Parquet files.
    """
    base_path = f"{HDFS_AGGREGATED_PATH}/{dataset_name}"
    logger.info(f"Reading aggregation: {dataset_name} from {base_path}")

    # Try to find parquet files (may be in subdirectories)
    all_files = list_hdfs_files(base_path)
    
    if not all_files:
        # Check subdirectories (partitioned data)
        url = f"{HDFS_NAMENODE}/webhdfs/v1{base_path}?op=LISTSTATUS&user.name=root"
        try:
            resp = requests.get(url, timeout=10)
            if resp.status_code == 200:
                data = resp.json()
                subdirs = [
                    f"{base_path}/{f['pathSuffix']}"
                    for f in data.get("FileStatuses", {}).get("FileStatus", [])
                    if f["type"] == "DIRECTORY"
                ]
                for subdir in subdirs:
                    all_files.extend(list_hdfs_files(subdir))
        except Exception as e:
            logger.error(f"Error listing subdirs: {e}")

    if not all_files:
        logger.warning(f"No Parquet files found for {dataset_name}")
        return None

    # Read and concatenate all Parquet files
    dfs = []
    for f in all_files:
        df = read_parquet_from_hdfs(f)
        if df is not None and len(df) > 0:
            dfs.append(df)

    if dfs:
        combined = pd.concat(dfs, ignore_index=True)
        logger.info(f"  Loaded {len(combined)} rows from {len(dfs)} files")
        return combined
    
    return None


def generate_quality_report(datasets):
    """
    Generates a data quality report for all delivered datasets.
    
    Args:
        datasets: dict of {name: DataFrame}
    
    Returns:
        dict: Quality report
    """
    report = {
        "generated_at": datetime.utcnow().isoformat(),
        "pipeline_version": "1.0.0",
        "datasets": {}
    }

    for name, df in datasets.items():
        if df is None:
            continue
        
        ds_report = {
            "total_rows": len(df),
            "total_columns": len(df.columns),
            "columns": list(df.columns),
            "missing_values": {},
            "data_types": {col: str(df[col].dtype) for col in df.columns},
        }

        # Missing value analysis
        for col in df.columns:
            null_count = int(df[col].isnull().sum())
            if null_count > 0:
                ds_report["missing_values"][col] = {
                    "count": null_count,
                    "percentage": round(null_count / len(df) * 100, 2)
                }

        # Numeric statistics
        numeric_cols = df.select_dtypes(include=["number"]).columns
        if len(numeric_cols) > 0:
            ds_report["numeric_summary"] = {}
            for col in numeric_cols:
                ds_report["numeric_summary"][col] = {
                    "mean": round(float(df[col].mean()), 2) if not df[col].isnull().all() else None,
                    "min": round(float(df[col].min()), 2) if not df[col].isnull().all() else None,
                    "max": round(float(df[col].max()), 2) if not df[col].isnull().all() else None,
                }

        report["datasets"][name] = ds_report

    return report


def deliver_data():
    """
    Main delivery function:
    1. Read aggregated data from HDFS
    2. Export as CSV and Parquet to output directory
    3. Generate data quality report
    4. Create metadata documentation
    """
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("DATA DELIVERY STARTED")
    logger.info(f"Timestamp: {datetime.utcnow().isoformat()}")
    logger.info(f"Output directory: {OUTPUT_DIR}")
    logger.info("=" * 60)

    # Wait for HDFS
    if not wait_for_hdfs():
        logger.error("HDFS not available. Aborting delivery.")
        sys.exit(1)

    # Create output directory
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs(f"{OUTPUT_DIR}/csv", exist_ok=True)
    os.makedirs(f"{OUTPUT_DIR}/parquet", exist_ok=True)

    # Read and export each aggregation
    delivered = {}
    for dataset_name in AGGREGATION_DATASETS:
        logger.info(f"\nProcessing: {dataset_name}")
        df = read_aggregation_from_hdfs(dataset_name)

        if df is not None and len(df) > 0:
            # Export as CSV
            csv_path = f"{OUTPUT_DIR}/csv/{dataset_name}.csv"
            df.to_csv(csv_path, index=False)
            logger.info(f"  CSV exported: {csv_path} ({len(df)} rows)")

            # Export as Parquet
            parquet_path = f"{OUTPUT_DIR}/parquet/{dataset_name}.parquet"
            df.to_parquet(parquet_path, index=False)
            logger.info(f"  Parquet exported: {parquet_path}")

            delivered[dataset_name] = df
        else:
            logger.warning(f"  No data available for {dataset_name}")

    # Generate data quality report
    if delivered:
        report = generate_quality_report(delivered)
        report_path = f"{OUTPUT_DIR}/data_quality_report.json"
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2)
        logger.info(f"\nData quality report: {report_path}")

    # Generate metadata
    metadata = {
        "pipeline_name": "Customer Spending Batch Processing Pipeline",
        "pipeline_version": "1.0.0",
        "delivery_timestamp": datetime.utcnow().isoformat(),
        "source_dataset": "customer_spending_1M_2018_2025.csv",
        "source_records": 1000001,
        "processing_stages": [
            "1. CSV Ingestion via Kafka Producer",
            "2. Kafka Consumer -> HDFS Raw Zone (Parquet)",
            "3. Spark Batch Processing (Cleaning + Feature Engineering)",
            "4. Spark Quarterly Aggregation (5 views)",
            "5. Data Delivery (CSV + Parquet export)"
        ],
        "delivered_datasets": {
            name: {
                "rows": len(df),
                "columns": len(df.columns),
                "formats": ["csv", "parquet"]
            }
            for name, df in delivered.items()
        },
        "data_qualities_ensured": [
            "Missing value imputation",
            "Duplicate removal",
            "Schema validation",
            "Data type enforcement",
            "Range validation (Age: 0-120, Amount: >= 0)"
        ]
    }
    
    metadata_path = f"{OUTPUT_DIR}/delivery_metadata.json"
    with open(metadata_path, "w") as f:
        json.dump(metadata, f, indent=2)
    logger.info(f"Delivery metadata: {metadata_path}")

    # ---- Summary ----
    elapsed = time.time() - start_time
    logger.info("=" * 60)
    logger.info("DATA DELIVERY COMPLETED")
    logger.info(f"Datasets delivered: {len(delivered)}")
    logger.info(f"Output directory:   {OUTPUT_DIR}")
    logger.info(f"Elapsed time:       {elapsed:.2f} seconds")
    logger.info("=" * 60)


if __name__ == "__main__":
    deliver_data()
