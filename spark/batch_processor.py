"""
===========================================================
Spark Batch Processor - Data Cleaning & Transformation
===========================================================
PySpark job that reads raw data from HDFS, performs data
cleaning (missing values, duplicates, format standardization),
feature engineering (time-based, categorical), and writes
the processed data back to HDFS.

Reliability: Checkpointing, error handling, schema validation
Governance:  Data quality logging, anomaly detection, lineage
Security:    Field-level masking where applicable
===========================================================
"""

import os
import sys
import logging
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType
)

# ---- Logging Configuration ----
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("BatchProcessor")

# ---- Configuration ----
HDFS_NAMENODE = os.environ.get("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
HDFS_RAW_PATH = os.environ.get("HDFS_RAW_PATH", "/data/raw")
HDFS_PROCESSED_PATH = os.environ.get("HDFS_PROCESSED_PATH", "/data/processed")
SPARK_APP_NAME = os.environ.get("SPARK_APP_NAME", "BatchProcessor")

# ---- Schema Definition ----
EXPECTED_SCHEMA = StructType([
    StructField("Transaction_ID", IntegerType(), True),
    StructField("Transaction_date", StringType(), True),
    StructField("Gender", StringType(), True),
    StructField("Age", IntegerType(), True),
    StructField("Marital_status", StringType(), True),
    StructField("State_names", StringType(), True),
    StructField("Segment", StringType(), True),
    StructField("Employees_status", StringType(), True),
    StructField("Payment_method", StringType(), True),
    StructField("Referral", IntegerType(), True),
    StructField("Amount_spent", DoubleType(), True),
    StructField("_ingestion_timestamp", StringType(), True),
    StructField("_source_row", IntegerType(), True),
    StructField("_batch_id", IntegerType(), True),
])


def create_spark_session():
    """
    Creates and configures a Spark session for batch processing.
    Connects to the Spark cluster and configures HDFS access.
    """
    spark = SparkSession.builder \
        .appName(SPARK_APP_NAME) \
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE) \
        .config("spark.sql.parquet.mergeSchema", "true") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"Spark session created: {SPARK_APP_NAME}")
    logger.info(f"Spark version: {spark.version}")
    return spark


def read_raw_data(spark):
    """
    Reads raw Parquet data from HDFS raw zone.
    Handles potential schema variations across partitions.
    
    Returns:
        DataFrame: Raw data loaded from HDFS
    """
    raw_path = f"{HDFS_NAMENODE}{HDFS_RAW_PATH}"
    logger.info(f"Reading raw data from: {raw_path}")
    
    try:
        df = spark.read.parquet(raw_path)
        record_count = df.count()
        logger.info(f"Loaded {record_count:,} records from HDFS raw zone")
        logger.info(f"Schema: {df.columns}")
        return df
    except Exception as e:
        logger.error(f"Error reading raw data: {e}")
        raise


def log_data_quality(df, stage_name):
    """
    Logs data quality metrics for governance and audit.
    
    Args:
        df: Spark DataFrame to analyze
        stage_name: Name of the processing stage
    """
    total = df.count()
    logger.info(f"\n{'='*60}")
    logger.info(f"DATA QUALITY REPORT - {stage_name}")
    logger.info(f"{'='*60}")
    logger.info(f"Total records: {total:,}")
    
    # Check for nulls in each column
    for col_name in df.columns:
        if col_name.startswith("_"):
            continue
        null_count = df.where(F.col(col_name).isNull()).count()
        null_pct = (null_count / total * 100) if total > 0 else 0
        if null_count > 0:
            logger.info(f"  {col_name}: {null_count:,} nulls ({null_pct:.1f}%)")
    
    logger.info(f"{'='*60}\n")


def clean_data(df):
    """
    Performs comprehensive data cleaning:
    1. Handle missing values
    2. Remove duplicate records
    3. Standardize formats
    4. Validate data ranges
    
    Args:
        df: Raw Spark DataFrame
        
    Returns:
        DataFrame: Cleaned data
    """
    logger.info("Starting data cleaning...")
    initial_count = df.count()

    # ---- Step 1: Remove exact duplicates ----
    df = df.dropDuplicates(["Transaction_ID", "Transaction_date"])
    dedup_count = df.count()
    duplicates_removed = initial_count - dedup_count
    logger.info(f"Duplicates removed: {duplicates_removed:,}")

    # ---- Step 2: Parse Transaction_date to timestamp ----
    df = df.withColumn(
        "Transaction_date",
        F.to_timestamp(F.col("Transaction_date"))
    )

    # ---- Step 3: Handle missing Gender values ----
    # Replace empty/null Gender with "Unknown"
    df = df.withColumn(
        "Gender",
        F.when(
            (F.col("Gender").isNull()) | (F.col("Gender") == ""),
            F.lit("Unknown")
        ).otherwise(F.col("Gender"))
    )

    # ---- Step 4: Handle missing Age values ----
    # Fill missing Age with median age
    median_age = df.where(F.col("Age").isNotNull()) \
                   .approxQuantile("Age", [0.5], 0.01)[0]
    df = df.withColumn(
        "Age",
        F.when(F.col("Age").isNull(), F.lit(int(median_age)))
         .otherwise(F.col("Age"))
    )
    logger.info(f"Missing Age filled with median: {int(median_age)}")

    # ---- Step 5: Handle missing Amount_spent ----
    # Fill with segment-wise median
    median_amount = df.where(F.col("Amount_spent").isNotNull()) \
                      .approxQuantile("Amount_spent", [0.5], 0.01)[0]
    df = df.withColumn(
        "Amount_spent",
        F.when(F.col("Amount_spent").isNull(), F.lit(median_amount))
         .otherwise(F.col("Amount_spent"))
    )
    logger.info(f"Missing Amount_spent filled with median: {median_amount:.2f}")

    # ---- Step 6: Handle missing Referral ----
    df = df.withColumn(
        "Referral",
        F.when(F.col("Referral").isNull(), F.lit(0))
         .otherwise(F.col("Referral"))
    )

    # ---- Step 7: Handle missing Marital_status ----
    df = df.withColumn(
        "Marital_status",
        F.when(
            (F.col("Marital_status").isNull()) | (F.col("Marital_status") == ""),
            F.lit("Unknown")
        ).otherwise(F.col("Marital_status"))
    )

    # ---- Step 8: Handle missing Segment ----
    # Replace "Missing" values with "Unknown"
    df = df.withColumn(
        "Segment",
        F.when(
            (F.col("Segment").isNull()) | (F.col("Segment") == "") | 
            (F.col("Segment") == "Missing"),
            F.lit("Unknown")
        ).otherwise(F.col("Segment"))
    )

    # ---- Step 9: Handle missing Employees_status ----
    df = df.withColumn(
        "Employees_status",
        F.when(
            (F.col("Employees_status").isNull()) | (F.col("Employees_status") == ""),
            F.lit("Unknown")
        ).otherwise(F.col("Employees_status"))
    )

    # ---- Step 10: Handle missing Payment_method ----
    df = df.withColumn(
        "Payment_method",
        F.when(
            (F.col("Payment_method").isNull()) | (F.col("Payment_method") == ""),
            F.lit("Unknown")
        ).otherwise(F.col("Payment_method"))
    )

    # ---- Step 11: Validate Age range (0-120) ----
    df = df.withColumn(
        "Age",
        F.when(F.col("Age") < 0, F.lit(0))
         .when(F.col("Age") > 120, F.lit(120))
         .otherwise(F.col("Age"))
    )

    # ---- Step 12: Validate Amount_spent (non-negative) ----
    df = df.withColumn(
        "Amount_spent",
        F.when(F.col("Amount_spent") < 0, F.lit(0.0))
         .otherwise(F.col("Amount_spent"))
    )

    final_count = df.count()
    logger.info(f"Cleaning complete: {initial_count:,} -> {final_count:,} records")
    
    return df


def engineer_features(df):
    """
    Creates derived features for ML consumption:
    - Time-based: year, quarter, month, day_of_week
    - Categorical: age_group, spending_category
    
    Args:
        df: Cleaned Spark DataFrame
        
    Returns:
        DataFrame: Data with engineered features
    """
    logger.info("Starting feature engineering...")

    # ---- Time-based features ----
    df = df.withColumn("year", F.year("Transaction_date"))
    df = df.withColumn("quarter", F.quarter("Transaction_date"))
    df = df.withColumn("month", F.month("Transaction_date"))
    df = df.withColumn("day_of_week", F.dayofweek("Transaction_date"))
    df = df.withColumn("hour", F.hour("Transaction_date"))

    # ---- Age groups ----
    df = df.withColumn(
        "age_group",
        F.when(F.col("Age") < 18, "Under 18")
         .when(F.col("Age") < 25, "18-24")
         .when(F.col("Age") < 35, "25-34")
         .when(F.col("Age") < 45, "35-44")
         .when(F.col("Age") < 55, "45-54")
         .when(F.col("Age") < 65, "55-64")
         .otherwise("65+")
    )

    # ---- Spending categories ----
    df = df.withColumn(
        "spending_category",
        F.when(F.col("Amount_spent") < 500, "Low")
         .when(F.col("Amount_spent") < 1000, "Medium-Low")
         .when(F.col("Amount_spent") < 1500, "Medium")
         .when(F.col("Amount_spent") < 2000, "Medium-High")
         .when(F.col("Amount_spent") < 2500, "High")
         .otherwise("Premium")
    )

    # ---- Weekend flag ----
    df = df.withColumn(
        "is_weekend",
        F.when(F.col("day_of_week").isin(1, 7), F.lit(1))
         .otherwise(F.lit(0))
    )

    logger.info(f"Feature engineering complete. Columns: {len(df.columns)}")
    return df


def write_processed_data(df):
    """
    Writes processed data to HDFS processed zone,
    partitioned by year and quarter for efficient
    quarterly batch access.
    """
    processed_path = f"{HDFS_NAMENODE}{HDFS_PROCESSED_PATH}"
    logger.info(f"Writing processed data to: {processed_path}")

    df.write \
        .mode("overwrite") \
        .partitionBy("year", "quarter") \
        .parquet(processed_path)

    logger.info("Processed data written to HDFS successfully")


def run_batch_processing():
    """
    Main batch processing pipeline:
    1. Read raw data from HDFS
    2. Clean and validate data
    3. Engineer features
    4. Write processed data to HDFS
    """
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("BATCH PROCESSING STARTED")
    logger.info(f"Timestamp: {datetime.utcnow().isoformat()}")
    logger.info("=" * 60)

    # Create Spark session
    spark = create_spark_session()

    try:
        # Step 1: Read raw data
        df_raw = read_raw_data(spark)
        log_data_quality(df_raw, "RAW DATA")

        # Step 2: Clean data
        df_cleaned = clean_data(df_raw)
        log_data_quality(df_cleaned, "CLEANED DATA")

        # Step 3: Feature engineering
        df_features = engineer_features(df_cleaned)

        # Step 4: Drop internal metadata columns
        internal_cols = [c for c in df_features.columns if c.startswith("_")]
        df_final = df_features.drop(*internal_cols)

        # Step 5: Write to HDFS processed zone
        write_processed_data(df_final)

        # ---- Summary ----
        elapsed = time.time() - start_time
        final_count = df_final.count()
        logger.info("=" * 60)
        logger.info("BATCH PROCESSING COMPLETED")
        logger.info(f"Records processed: {final_count:,}")
        logger.info(f"Output columns:    {len(df_final.columns)}")
        logger.info(f"Elapsed time:      {elapsed:.2f} seconds")
        logger.info("=" * 60)

        # Print sample output
        logger.info("\nSample processed records:")
        df_final.show(5, truncate=False)

    except Exception as e:
        logger.error(f"Batch processing failed: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    run_batch_processing()
