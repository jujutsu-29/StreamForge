#!/usr/bin/env python3
"""
StreamForge Silver Quarantine - Matches defect log records to Bronze/Silver data.
Creates quarantine table with defect records for reconciliation.
"""

import os
import sys
import logging
import json
from datetime import datetime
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


class SilverQuarantine:
    """Quarantine table builder matching defect log records."""

    def __init__(self, app_name: str = "streamforge-silver-quarantine"):
        self.app_name = app_name
        self.spark = None

        # Business keys for matching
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

    def load_defect_log(self) -> DataFrame:
        """Load defect log from generated data."""
        # Defect log is in data/generated/defect_log.csv
        defect_path = "/opt/data/generated/defect_log.csv"

        logger.info(f"Loading defect log from {defect_path}")
        defect_df = self.spark.read.option("header", "true").csv(defect_path)

        logger.info(f"Defect log: {defect_df.count()} records")
        return defect_df

    def read_bronze(self, topic: str) -> DataFrame:
        """Read Bronze Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        table_path = f"{base_path}/{topic}"

        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Bronze {topic}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Bronze {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def read_silver(self, topic: str) -> DataFrame:
        """Read Silver Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"

        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Silver {topic}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Silver {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def find_defective_records(self, bronze_df: DataFrame, defect_df: DataFrame, topic: str) -> DataFrame:
        """Find Bronze records that match defect log entries."""
        keys = self.business_keys.get(topic, [])

        if not keys:
            logger.warning(f"No business keys for {topic}, cannot match defects")
            return self.spark.createDataFrame([], bronze_df.schema)

        # Filter defect log for this topic (defect log uses 'entity' for topic name, 'key' for entity ID)
        topic_defects = defect_df.filter(F.col("entity") == topic)

        if topic_defects.count() == 0:
            logger.info(f"No defects for {topic}")
            return self.spark.createDataFrame([], bronze_df.schema)

        # Get defective IDs (column is 'key' in defect log)
        defect_ids = [row["key"] for row in topic_defects.select("key").collect()]

        # Find matching records in Bronze
        quarantine_df = bronze_df.filter(F.col(keys[0]).isin(defect_ids))

        logger.info(f"Found {quarantine_df.count()} defective records in Bronze {topic} (from {len(defect_ids)} defect IDs)")
        return quarantine_df

    def write_quarantine(self, quarantine_df: DataFrame, topic: str) -> None:
        """Write quarantine records to Delta table."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "quarantine")
        table_path = f"{base_path}/{topic}"

        logger.info(f"Writing quarantine for {topic} to {table_path}")

        # Add quarantine metadata
        q_df = quarantine_df.withColumn("_quarantine_ts", F.current_timestamp()) \
                           .withColumn("_quarantine_reason", F.lit("defect_log_match"))

        silver_exists = DeltaTable.isDeltaTable(self.spark, table_path)

        if silver_exists:
            q_df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
        else:
            q_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

    def run(self, topics: List[str] = None) -> List[Dict]:
        """Run quarantine matching for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        # Load defect log once
        defect_df = self.load_defect_log()

        results = []
        for topic in topics:
            try:
                logger.info(f"=== Quarantine matching for {topic} ===")

                bronze_df = self.read_bronze(topic)
                if bronze_df.count() == 0:
                    logger.info(f"No Bronze data for {topic}, skipping")
                    results.append({"topic": topic, "bronze_count": 0, "quarantine_count": 0})
                    continue

                # Find defective records
                quarantine_df = self.find_defective_records(bronze_df, defect_df, topic)
                quarantine_count = quarantine_df.count()

                if quarantine_count > 0:
                    self.write_quarantine(quarantine_df, topic)
                    logger.info(f"Quarantined {quarantine_count} records for {topic}")
                else:
                    logger.info(f"No quarantine records for {topic}")

                results.append({
                    "topic": topic,
                    "bronze_count": bronze_df.count(),
                    "quarantine_count": quarantine_count
                })

            except Exception as e:
                logger.error(f"Failed quarantine for {topic}: {e}", exc_info=True)
                results.append({"topic": topic, "error": str(e)})

        # Summary
        logger.info("=== Quarantine Summary ===")
        total_bronze = sum(r.get("bronze_count", 0) for r in results)
        total_quarantine = sum(r.get("quarantine_count", 0) for r in results)
        logger.info(f"Total: Bronze={total_bronze}, Quarantined={total_quarantine}")

        for r in results:
            if "error" in r:
                logger.error(f"  {r['topic']}: ERROR - {r['error']}")
            else:
                logger.info(f"  {r['topic']}: Bronze={r['bronze_count']}, Quarantine={r['quarantine_count']}")

        return results


def main():
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge Silver Quarantine")
    parser.add_argument("--topics", nargs="+", help="Specific topics to process (default: all)")

    args = parser.parse_args()

    quarantine = SilverQuarantine()

    try:
        results = quarantine.run(args.topics)
        errors = [r for r in results if "error" in r]
        if errors:
            sys.exit(1)
    except Exception as e:
        logger.error(f"Quarantine failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()