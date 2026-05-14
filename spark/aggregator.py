"""
===========================================================
Spark Aggregator - Quarterly Data Aggregation
===========================================================
PySpark job that reads processed data from HDFS and produces
quarterly aggregated datasets optimized for ML consumption.
Generates multi-dimensional aggregations by state, segment,
payment method, gender, and age group.

Governance: Aggregation lineage, quality metrics
===========================================================
"""

import os
import sys
import logging
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---- Logging Configuration ----
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("Aggregator")

# ---- Configuration ----
HDFS_NAMENODE = os.environ.get("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
HDFS_PROCESSED_PATH = os.environ.get("HDFS_PROCESSED_PATH", "/data/processed")
HDFS_AGGREGATED_PATH = os.environ.get("HDFS_AGGREGATED_PATH", "/data/aggregated")
SPARK_APP_NAME = "QuarterlyAggregator"


def create_spark_session():
    """Creates Spark session for aggregation jobs."""
    spark = SparkSession.builder \
        .appName(SPARK_APP_NAME) \
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE) \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"Spark session created: {SPARK_APP_NAME}")
    return spark


def read_processed_data(spark):
    """Reads processed Parquet data from HDFS."""
    path = f"{HDFS_NAMENODE}{HDFS_PROCESSED_PATH}"
    logger.info(f"Reading processed data from: {path}")
    
    df = spark.read.parquet(path)
    count = df.count()
    logger.info(f"Loaded {count:,} processed records")
    return df


def aggregate_by_state_quarter(df):
    """
    Aggregation 1: State-level quarterly spending summary.
    Groups by State, Year, Quarter and computes spending metrics.
    """
    logger.info("Computing State-Quarter aggregation...")
    
    agg_df = df.groupBy("State_names", "year", "quarter") \
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("Amount_spent").alias("total_spend"),
            F.avg("Amount_spent").alias("avg_spend"),
            F.min("Amount_spent").alias("min_spend"),
            F.max("Amount_spent").alias("max_spend"),
            F.stddev("Amount_spent").alias("stddev_spend"),
            F.countDistinct("Transaction_ID").alias("unique_customers"),
            F.avg("Age").alias("avg_age"),
        ) \
        .withColumn("total_spend", F.round("total_spend", 2)) \
        .withColumn("avg_spend", F.round("avg_spend", 2)) \
        .withColumn("stddev_spend", F.round("stddev_spend", 2)) \
        .withColumn("avg_age", F.round("avg_age", 1)) \
        .orderBy("State_names", "year", "quarter")

    logger.info(f"State-Quarter aggregation: {agg_df.count()} rows")
    return agg_df


def aggregate_by_segment(df):
    """
    Aggregation 2: Customer segment analysis.
    Groups by Segment, Year, Quarter for segment performance.
    """
    logger.info("Computing Segment aggregation...")
    
    agg_df = df.groupBy("Segment", "year", "quarter") \
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("Amount_spent").alias("total_spend"),
            F.avg("Amount_spent").alias("avg_spend"),
            F.countDistinct("Payment_method").alias("payment_methods_used"),
            F.sum(F.when(F.col("Referral") == 1, 1).otherwise(0)).alias("referral_count"),
            F.avg("Age").alias("avg_age"),
        ) \
        .withColumn("total_spend", F.round("total_spend", 2)) \
        .withColumn("avg_spend", F.round("avg_spend", 2)) \
        .withColumn("referral_rate", F.round(
            F.col("referral_count") / F.col("transaction_count") * 100, 2
        )) \
        .orderBy("Segment", "year", "quarter")

    logger.info(f"Segment aggregation: {agg_df.count()} rows")
    return agg_df


def aggregate_by_demographics(df):
    """
    Aggregation 3: Demographic spending patterns.
    Groups by Gender, Age Group, Marital Status for ML features.
    """
    logger.info("Computing Demographics aggregation...")
    
    agg_df = df.groupBy("Gender", "age_group", "Marital_status", "year", "quarter") \
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("Amount_spent").alias("total_spend"),
            F.avg("Amount_spent").alias("avg_spend"),
            F.sum(F.when(F.col("is_weekend") == 1, 1).otherwise(0)).alias("weekend_transactions"),
        ) \
        .withColumn("total_spend", F.round("total_spend", 2)) \
        .withColumn("avg_spend", F.round("avg_spend", 2)) \
        .withColumn("weekend_ratio", F.round(
            F.col("weekend_transactions") / F.col("transaction_count") * 100, 2
        )) \
        .orderBy("Gender", "age_group", "year", "quarter")

    logger.info(f"Demographics aggregation: {agg_df.count()} rows")
    return agg_df


def aggregate_by_payment(df):
    """
    Aggregation 4: Payment method analysis.
    Groups by Payment Method, Year, Quarter.
    """
    logger.info("Computing Payment Method aggregation...")
    
    agg_df = df.groupBy("Payment_method", "year", "quarter") \
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("Amount_spent").alias("total_spend"),
            F.avg("Amount_spent").alias("avg_spend"),
            F.avg("Age").alias("avg_customer_age"),
        ) \
        .withColumn("total_spend", F.round("total_spend", 2)) \
        .withColumn("avg_spend", F.round("avg_spend", 2)) \
        .withColumn("avg_customer_age", F.round("avg_customer_age", 1)) \
        .orderBy("Payment_method", "year", "quarter")

    logger.info(f"Payment method aggregation: {agg_df.count()} rows")
    return agg_df


def aggregate_overall_summary(df):
    """
    Aggregation 5: Overall quarterly summary for ML pipeline.
    Single-row-per-quarter summary statistics.
    """
    logger.info("Computing Overall Summary aggregation...")
    
    agg_df = df.groupBy("year", "quarter") \
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum("Amount_spent").alias("total_revenue"),
            F.avg("Amount_spent").alias("avg_transaction_value"),
            F.stddev("Amount_spent").alias("stddev_transaction_value"),
            F.countDistinct("State_names").alias("active_states"),
            F.countDistinct("Segment").alias("active_segments"),
            F.avg("Age").alias("avg_customer_age"),
            F.sum(F.when(F.col("Gender") == "Female", 1).otherwise(0)).alias("female_count"),
            F.sum(F.when(F.col("Gender") == "Male", 1).otherwise(0)).alias("male_count"),
            F.sum(F.when(F.col("Referral") == 1, 1).otherwise(0)).alias("total_referrals"),
        ) \
        .withColumn("total_revenue", F.round("total_revenue", 2)) \
        .withColumn("avg_transaction_value", F.round("avg_transaction_value", 2)) \
        .withColumn("stddev_transaction_value", F.round("stddev_transaction_value", 2)) \
        .withColumn("avg_customer_age", F.round("avg_customer_age", 1)) \
        .withColumn("referral_rate", F.round(
            F.col("total_referrals") / F.col("total_transactions") * 100, 2
        )) \
        .orderBy("year", "quarter")

    logger.info(f"Overall summary: {agg_df.count()} rows")
    return agg_df


def write_aggregation(df, name):
    """Writes an aggregated DataFrame to HDFS."""
    path = f"{HDFS_NAMENODE}{HDFS_AGGREGATED_PATH}/{name}"
    logger.info(f"Writing aggregation '{name}' to: {path}")
    
    df.coalesce(1) \
      .write \
      .mode("overwrite") \
      .parquet(path)
    
    logger.info(f"Aggregation '{name}' written successfully")


def run_aggregation():
    """
    Main aggregation pipeline:
    1. Read processed data from HDFS
    2. Compute multiple aggregation views
    3. Write all aggregations to HDFS aggregated zone
    """
    start_time = time.time()
    logger.info("=" * 60)
    logger.info("QUARTERLY AGGREGATION STARTED")
    logger.info(f"Timestamp: {datetime.utcnow().isoformat()}")
    logger.info("=" * 60)

    spark = create_spark_session()

    try:
        # Read processed data
        df = read_processed_data(spark)

        # Compute aggregations
        agg_state = aggregate_by_state_quarter(df)
        agg_segment = aggregate_by_segment(df)
        agg_demo = aggregate_by_demographics(df)
        agg_payment = aggregate_by_payment(df)
        agg_summary = aggregate_overall_summary(df)

        # Write all aggregations to HDFS
        write_aggregation(agg_state, "by_state_quarter")
        write_aggregation(agg_segment, "by_segment")
        write_aggregation(agg_demo, "by_demographics")
        write_aggregation(agg_payment, "by_payment_method")
        write_aggregation(agg_summary, "overall_summary")

        # ---- Summary ----
        elapsed = time.time() - start_time
        logger.info("=" * 60)
        logger.info("QUARTERLY AGGREGATION COMPLETED")
        logger.info(f"Aggregations produced: 5")
        logger.info(f"Elapsed time: {elapsed:.2f} seconds")
        logger.info("=" * 60)

        # Show sample of overall summary
        logger.info("\nQuarterly Summary:")
        agg_summary.show(truncate=False)

    except Exception as e:
        logger.error(f"Aggregation failed: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    run_aggregation()
