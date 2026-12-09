#!/usr/bin/env python3
"""
StreamForge Silver Layer Build - Bronze to Silver with MERGE Upserts
Deduplicates by business key (latest event time), idempotent MERGE into Silver.
Handles late data: older events never overwrite newer ones.
Supports incremental processing via pipeline_watermarks table.
Handles soft deletes + deleted-then-reinserted keys.
"""

import os
import sys
import logging
from typing import Dict, List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, LongType, StructType, StructField, BooleanType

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

        # Deleted flag column in Bronze
        self.deleted_flag_col = '_is_deleted'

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

    def read_bronze(self, topic: str, incremental: bool = True) -> DataFrame:
        """Read Bronze Delta table. If incremental, only reads new records since last watermark."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        table_path = f"{base_path}/{topic}"

        logger.info(f"Reading Bronze {topic} from {table_path} (incremental={incremental})")
        df = self.spark.read.format("delta").load(table_path)

        # Filter out Bronze metadata columns we don't need
        drop_cols = ['_ingestion_ts', '_source_topic', 'topic', 'partition', 'offset', 'kafka_timestamp']
        for col in drop_cols:
            if col in df.columns:
                df = df.drop(col)

        if incremental:
            # Get last processed watermark
            last_watermark = self.get_watermark(topic)
            if last_watermark:
                event_time = self.event_time_cols.get(topic, 'updated_at')
                if event_time in df.columns:
                    df = df.filter(F.col(event_time) > last_watermark)
                    logger.info(f"Incremental read: filtering {topic} where {event_time} > {last_watermark}")

        logger.info(f"Bronze {topic}: {df.count()} records")
        return df

    def get_watermark(self, topic: str) -> Optional[str]:
        """Get last processed watermark for a topic from pipeline_watermarks table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        watermark_path = f"{base_path}/_pipeline_watermarks"

        try:
            watermark_df = self.spark.read.format("delta").load(watermark_path)
            result = watermark_df.filter(F.col("topic") == topic).agg(F.max("last_event_time")).collect()
            if result and result[0][0]:
                return str(result[0][0])
        except:
            pass
        return None

    def update_watermark(self, topic: str, max_event_time: str) -> None:
        """Update watermark for a topic in pipeline_watermarks table."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        watermark_path = f"{base_path}/_pipeline_watermarks"

        # Create watermark record
        watermark_data = [{
            "topic": topic,
            "last_event_time": max_event_time,
            "updated_at": F.current_timestamp()
        }]

        watermark_df = self.spark.createDataFrame(watermark_data, [
            StructField("topic", StringType(), False),
            StructField("last_event_time", TimestampType(), False),
            StructField("updated_at", TimestampType(), False)
        ])

        if DeltaTable.isDeltaTable(self.spark, watermark_path):
            watermark_table = DeltaTable.forPath(self.spark, watermark_path)
            watermark_table.alias("target").merge(
                watermark_df.alias("source"),
                "target.topic = source.topic"
            ).whenMatchedUpdate(set={
                "last_event_time": "source.last_event_time",
                "updated_at": "source.updated_at"
            }).whenNotMatchedInsertAll().execute()
        else:
            watermark_df.write.format("delta").mode("overwrite").save(watermark_path)

        logger.info(f"Updated watermark for {topic} to {max_event_time}")

    def deduplicate(self, df: DataFrame, topic: str) -> DataFrame:
        """Deduplicate by business key, keeping latest event time (tie-break on offset).

        Handles deleted-then-reinserted: if a key was deleted (_is_deleted=true) and
        later reinserted (_is_deleted=false with newer event_time), the reinsertion wins.
        """
        keys = self.business_keys.get(topic, [])
        event_time = self.event_time_cols.get(topic, 'updated_at')

        if not keys or event_time not in df.columns:
            logger.warning(f"No deduplication keys or event time for {topic}, skipping dedup")
            return df

        logger.info(f"Deduplicating {topic} on keys={keys}, event_time={event_time}")

        from pyspark.sql import Window
        # Tie-break: prefer non-deleted, then latest event_time, then highest offset
        order_cols = []
        if self.deleted_flag_col in df.columns:
            order_cols.append(F.col(self.deleted_flag_col).asc())  # False (0) before True (1) - non-deleted wins
        order_cols.append(F.col(event_time).desc())
        if '_kafka_offset' in df.columns:
            order_cols.append(F.col('_kafka_offset').desc())

        window_spec = Window.partitionBy(*keys).orderBy(*order_cols)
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

        silver_df = df.withColumn("_silver_ts", current_timestamp()) \
                      .withColumn("_silver_batch_id", lit("batch_" + F.date_format(current_timestamp(), "yyyyMMdd_HHmmss")))

        return silver_df

    def merge_to_silver(self, df: DataFrame, topic: str, full_refresh: bool = False) -> None:
        """MERGE into Silver Delta table with upsert logic.

        Condition: WHEN MATCHED AND source.updated_at >= target.updated_at THEN UPDATE
        This ensures older data never overwrites newer data.

        Soft delete handling:
        - If source has _is_deleted=true, set target.is_active=false, deleted_at=source.updated_at
        - If source has _is_deleted=false and target was deleted, set is_active=true, reinserted_at=source.updated_at
        """
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"
        keys = self.business_keys.get(topic, [])
        event_time = self.event_time_cols.get(topic, 'updated_at')

        logger.info(f"MERGE {topic} to Silver at {table_path} (full_refresh={full_refresh})")

        if not keys:
            logger.warning(f"No business keys for {topic}, doing append only")
            df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
            return

        # Check if Silver table exists
        silver_exists = DeltaTable.isDeltaTable(self.spark, table_path)

        if silver_exists and not full_refresh:
            silver_table = DeltaTable.forPath(self.spark, table_path)

            # Build merge condition
            merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in keys])

            # Build update set with soft delete logic
            update_set = {}
            for c in df.columns:
                if c in keys:
                    continue
                if c == self.deleted_flag_col:
                    # Handle soft delete flag
                    update_set["is_active"] = F.when(F.col(f"source.{c}") == True, F.lit(False)).otherwise(F.lit(True))
                    update_set["deleted_at"] = F.when(F.col(f"source.{c}") == True, F.col(f"source.{event_time}")).otherwise(F.col("target.deleted_at"))
                    update_set["reinserted_at"] = F.when(
                        (F.col(f"source.{c}") == False) & (F.col("target.is_active") == False),
                        F.col(f"source.{event_time}")
                    ).otherwise(F.col("target.reinserted_at"))
                else:
                    update_set[c] = f"source.{c}"

            # MERGE: only update if source is newer or equal (late data protection)
            # Soft delete takes precedence: if source is deleted, always apply
            delete_condition = f"source.{self.deleted_flag_col} == true"
            update_condition = f"({delete_condition}) OR (source.{event_time} >= target.{event_time})"

            silver_table.alias("target").merge(
                df.alias("source"),
                merge_condition
            ).whenMatchedUpdate(
                condition=update_condition,
                set=update_set
            ).whenNotMatchedInsertAll().execute()

            logger.info(f"MERGE completed for {topic} (late data protected, soft deletes handled)")
        else:
            # First run or full refresh - create/overwrite table
            # Add Silver-specific columns for soft delete tracking
            if self.deleted_flag_col in df.columns:
                df = df.withColumn("is_active", F.when(F.col(self.deleted_flag_col) == True, F.lit(False)).otherwise(F.lit(True))) \
                       .withColumn("deleted_at", F.when(F.col(self.deleted_flag_col) == True, F.col(event_time)).otherwise(F.lit(None).cast(TimestampType()))) \
                       .withColumn("reinserted_at", F.lit(None).cast(TimestampType()))
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new Silver table for {topic}")

        # Update watermark with max event time from processed data
        if event_time in df.columns and df.count() > 0:
            max_time = df.agg(F.max(event_time)).collect()[0][0]
            if max_time:
                self.update_watermark(topic, str(max_time))

    def process_topic(self, topic: str, full_refresh: bool = False) -> Dict:
        """Process a single topic: read Bronze -> dedup -> MERGE to Silver."""
        logger.info(f"=== Processing {topic} (full_refresh={full_refresh}) ===")

        # Read Bronze
        bronze_df = self.read_bronze(topic, incremental=not full_refresh)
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
        self.merge_to_silver(silver_df, topic, full_refresh=full_refresh)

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

    def run(self, topics: List[str] = None, full_refresh: bool = False) -> List[Dict]:
        """Run Silver build for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        results = []
        for topic in topics:
            try:
                result = self.process_topic(topic, full_refresh=full_refresh)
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
    parser.add_argument("--full-refresh", action="store_true", help="Ignore watermarks, reprocess all Bronze data")

    args = parser.parse_args()

    builder = SilverBuilder()

    try:
        results = builder.run(args.topics, full_refresh=args.full_refresh)
        # Check for errors
        errors = [r for r in results if "error" in r]
        if errors:
            sys.exit(1)
    except Exception as e:
        logger.error(f"Silver build failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()