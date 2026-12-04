#!/usr/bin/env python3
"""
StreamForge Silver Layer Build - Bronze to Silver with MERGE Upserts
Deduplicates by business key (latest event time), idempotent MERGE into Silver.
"""

import os
import sys
import logging
from typing import Dict, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, StructField

# Add common to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from common import (
    get_spark_session,
    get_delta_config,
    get_s3_config,
    TOPIC_SCHEMAS,
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SilverBuilder:
    """Silver layer builder with MERGE upserts for deduplication."""

    def __init__(self, app_name: str = "streamforge-silver-build"):
        self.app_name = app_name
        self.spark = None

        # Business keys for deduplication
        self.business_keys = {
            'customers': ['customer_id'],
            'sellers': ['seller_id'],
            'products': ['product_id'],
            'orders': ['order_id'],
            'order_items': ['order_item_id'],
            'payments': ['payment_id'],
            'refunds': ['refund_id'],
            'seller_verification': ['verification_id'],
        }

        # Event time columns for "latest wins" deduplication
        self.event_time_cols = {
            'customers': 'updated_at',
            'sellers': 'updated_at',
            'products': 'updated_at',
            'orders': 'updated_at',
            'order_items': 'updated_at',
            'payments': 'updated_at',
            'refunds': 'updated_at',
            'seller_verification': 'updated_at',
        }

    def create_spark_session(self) -> SparkSession:
        """Create Spark session with Delta Lake and S3 support."""
        s3_config = get_s3_config()

        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )

        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return self.spark

    def read_bronze(self, topic: str) -> DataFrame:
        """Read Bronze Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        table_path = f"{base_path}/{topic}"

        logger.info(f"Reading Bronze {topic} from {table_path}")
        df = self.spark.read.format("delta").load(table_path)

        # Filter out Bronze metadata columns we don't need
        drop_cols = ['_ingestion_ts', '_source_topic', 'topic', 'partition', 'offset', 'kafka_timestamp']
        for col in drop_cols:
            if col in df.columns:
                df = df.drop(col)

        logger.info(f"Bronze {topic}: {df.count()} records")
        return df

    def deduplicate(self, df: DataFrame, topic: str) -> DataFrame:
        """Deduplicate by business key, keeping latest event time."""
        keys = self.business_keys.get(topic, [])
        event_time = self.event_time_cols.get(topic, 'updated_at')

        if not keys or event_time not in df.columns:
            logger.warning(f"No deduplication keys or event time for {topic}, skipping dedup")
            return df

        logger.info(f"Deduplicating {topic} on keys={keys}, event_time={event_time}")

        from pyspark.sql import Window
        window_spec = Window.partitionBy(*keys).orderBy(F.col(event_time).desc())
        deduped = df.withColumn("_rn", F.row_number().over(window_spec)) \
                    .filter(F.col("_rn") == 1) \
                    .drop("_rn")

        original_count = df.count()
        deduped_count = deduped.count()
        logger.info(f"Deduplication: {original_count} -> {deduped_count} (removed {original_count - deduped_count} duplicates)")

        return deduped

    def add_silver_metadata(self, df: DataFrame, topic: str) -> DataFrame:
        """Add Silver layer metadata columns."""
        from pyspark.sql.functions import current_timestamp, lit

        # Add surrogate key for dimension tables (will be used in Gold)
        silver_df = df.withColumn("_silver_ts", current_timestamp()) \
                      .withColumn("_silver_batch_id", lit("batch_" + F.date_format(current_timestamp(), "yyyyMMdd_HHmmss")))

        return silver_df

    def merge_to_silver(self, df: DataFrame, topic: str) -> None:
        """MERGE into Silver Delta table with upsert logic."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"
        keys = self.business_keys.get(topic, [])

        logger.info(f"MERGE {topic} to Silver at {table_path}")

        if not keys:
            logger.warning(f"No business keys for {topic}, doing append only")
            df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
            return

        # Check if Silver table exists
        silver_exists = DeltaTable.isDeltaTable(self.spark, table_path)

        if silver_exists:
            silver_table = DeltaTable.forPath(self.spark, table_path)

            # Build merge condition
            merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in keys])

            # MERGE: update if exists, insert if new
            silver_table.alias("target").merge(
                df.alias("source"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

            logger.info(f"MERGE completed for {topic}")
        else:
            # First run - create table
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new Silver table for {topic}")

    def write_quarantine(self, topic: str, duplicate_count: int) -> None:
        """Write quarantine records for defect log matching."""
        # This will be expanded in silver_quarantine.py
        pass

    def process_topic(self, topic: str) -> Dict:
        """Process a single topic: read Bronze -> dedup -> MERGE to Silver."""
        logger.info(f"=== Processing {topic} ===")

        # Read Bronze
        bronze_df = self.read_bronze(topic)
        bronze_count = bronze_df.count()

        if bronze_count == 0:
            logger.info(f"No data in Bronze {topic}, skipping")
            return {"topic": topic, "bronze_count": 0, "silver_count": 0, "duplicates_removed": 0}

        # Deduplicate
        deduped_df = self.deduplicate(bronze_df, topic)
        deduped_count = deduped_df.count()
        duplicates_removed = bronze_count - deduped_count

        # Add Silver metadata
        silver_df = self.add_silver_metadata(deduped_df, topic)

        # MERGE to Silver
        self.merge_to_silver(silver_df, topic)

        # Verify Silver count
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"
        silver_count = self.spark.read.format("delta").load(table_path).count()

        logger.info(f"=== {topic} complete: Bronze={bronze_count}, Silver={silver_count}, Duplicates={duplicates_removed} ===")

        return {
            "topic": topic,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "duplicates_removed": duplicates_removed
        }

    def run(self, topics: List[str] = None) -> List[Dict]:
        """Run Silver build for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        results = []
        for topic in topics:
            try:
                result = self.process_topic(topic)
                results.append(result)
            except Exception as e:
                logger.error(f"Failed to process {topic}: {e}", exc_info=True)
                results.append({"topic": topic, "error": str(e)})

        # Summary
        logger.info("=== Silver Build Summary ===")
        total_bronze = sum(r.get("bronze_count", 0) for r in results)
        total_silver = sum(r.get("silver_count", 0) for r in results)
        total_dupes = sum(r.get("duplicates_removed", 0) for r in results)
        logger.info(f"Total: Bronze={total_bronze}, Silver={total_silver}, Duplicates removed={total_dupes}")

        for r in results:
            if "error" in r:
                logger.error(f"  {r['topic']}: ERROR - {r['error']}")
            else:
                logger.info(f"  {r['topic']}: Bronze={r['bronze_count']}, Silver={r['silver_count']}, Dupes={r['duplicates_removed']}")

        return results


def main():
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge Silver Build")
    parser.add_argument("--topics", nargs="+", help="Specific topics to process (default: all)")

    args = parser.parse_args()

    builder = SilverBuilder()

    try:
        results = builder.run(args.topics)
        # Check for errors
        errors = [r for r in results if "error" in r]
        if errors:
            sys.exit(1)
    except Exception as e:
        logger.error(f"Silver build failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()