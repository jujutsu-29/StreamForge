#!/usr/bin/env python3
"""
StreamForge Silver Layer Build - Bronze to Silver with MERGE Upserts
Deduplicates by business key (latest event time), idempotent MERGE into Silver.
Handles late data: older events never overwrite newer ones.
Supports incremental processing via pipeline_watermarks table.
Watermark tracks _ingest_ts (landing time in Bronze), NOT event time.
"""

import os
import sys
import logging
from datetime import datetime
from typing import Dict, List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, StructType, StructField
from pyspark.sql.utils import AnalysisException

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

# Watermark schema - tracks _ingest_ts (landing time in Bronze), NOT event time
WM_SCHEMA = StructType([
    StructField("topic", StringType(), False),
    StructField("last_ingest_ts", TimestampType(), False),
    StructField("updated_at", TimestampType(), False),
])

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

        # Event time columns for "latest wins" deduplication (used ONLY for dedupe ordering, NOT for watermark)
        self.event_time_cols = {
            'customers': 'updated_at',
            'sellers': 'updated_at',
            'products': 'updated_at',
            'orders': 'updated_at',
            'order_items': 'created_at',
            'payments': 'payment_ts',
            'refunds': 'refund_ts',
            'seller_verification': 'verification_ts',
        }

        # No _is_deleted column in generator/schemas - soft delete code removed
        # If needed later, add to generator/schemas first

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

    def _wm_path(self) -> str:
        """Get watermark table path."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        return f"{base_path}/_pipeline_watermarks"

    def read_bronze(self, topic: str, incremental: bool = True) -> DataFrame:
        """Read Bronze Delta table. If incremental, only reads new records since last _ingest_ts watermark."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        table_path = f"{base_path}/{topic}"

        logger.info(f"Reading Bronze {topic} from {table_path} (incremental={incremental})")
        df = self.spark.read.format("delta").load(table_path)

        # Filter out Bronze metadata columns we don't need (keep _ingest_ts for watermark)
        drop_cols = ['_source_topic', 'topic', 'partition', 'offset', 'kafka_timestamp']
        for col in drop_cols:
            if col in df.columns:
                df = df.drop(col)

        if incremental:
            # Get last processed watermark (based on _ingest_ts, NOT event time)
            last_watermark = self.get_watermark(topic)
            if last_watermark:
                if "_ingest_ts" in df.columns:
                    df = df.filter(F.col("_ingest_ts") > F.lit(last_watermark))
                    logger.info(f"Incremental read: filtering {topic} where _ingest_ts > {last_watermark}")
                else:
                    logger.warning(f"_ingest_ts column missing in Bronze {topic}, skipping incremental filter")

        logger.info(f"Bronze {topic}: {df.count()} records")
        return df

    def get_watermark(self, topic: str) -> Optional[datetime]:
        """Get last processed _ingest_ts watermark for a topic from pipeline_watermarks table."""
        try:
            df = self.spark.read.format("delta").load(self._wm_path())
        except AnalysisException:  # table does not exist yet -> first run
            return None

        row = df.filter(F.col("topic") == topic).agg(F.max("last_ingest_ts")).collect()
        if row and row[0][0]:
            return row[0][0]
        return None

    def update_watermark(self, topic: str, max_ingest_ts: datetime) -> None:
        """Update watermark for a topic in pipeline_watermarks table."""
        from delta.tables import DeltaTable

        path = self._wm_path()
        src = self.spark.createDataFrame([(topic, max_ingest_ts, datetime.utcnow())], WM_SCHEMA)

        if DeltaTable.isDeltaTable(self.spark, path):
            (DeltaTable.forPath(self.spark, path).alias("t")
                .merge(src.alias("s"), "t.topic = s.topic")
                .whenMatchedUpdate(set={"last_ingest_ts": "s.last_ingest_ts", "updated_at": "s.updated_at"})
                .whenNotMatchedInsertAll().execute())
        else:
            src.write.format("delta").save(path)

        logger.info(f"Updated watermark for {topic} to {max_ingest_ts}")

    def deduplicate(self, df: DataFrame, topic: str) -> DataFrame:
        """Deduplicate by business key, keeping latest event time (tie-break on offset).

        Orders by event_time DESC, then _kafka_offset DESC (newer offset wins).
        """
        keys = self.business_keys.get(topic, [])
        event_time = self.event_time_cols.get(topic, 'updated_at')

        if not keys or event_time not in df.columns:
            logger.warning(f"No deduplication keys or event time for {topic}, skipping dedup")
            return df

        logger.info(f"Deduplicating {topic} on keys={keys}, event_time={event_time}")

        from pyspark.sql import Window
        # Order by event_time DESC, then _kafka_offset DESC (newer offset wins)
        order_cols = [F.col(event_time).desc()]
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

        if topic in ("customers", "sellers"):
            from batch.silver_quarantine import EMAIL_RE
            salt = os.environ["PII_SALT"]
            if not salt:
                raise ValueError("PII_SALT is required for Silver")
            # Retain the validation result without storing cleartext in Silver.
            silver_df = silver_df.withColumn("_malformed_email", ~F.col("email").rlike(EMAIL_RE))
            for field in ("email", "phone", "bank_account"):
                if field in silver_df.columns:
                    silver_df = silver_df.withColumn(
                        field, F.sha2(F.concat(F.lit(salt + ":"), F.col(field)), 256)
                    )
        return silver_df

    def merge_to_silver(self, df: DataFrame, topic: str, full_refresh: bool = False) -> None:
        """MERGE into Silver Delta table with upsert logic.

        Condition: WHEN MATCHED AND source.updated_at >= target.updated_at THEN UPDATE
        This ensures older data never overwrites newer data.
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

            # MERGE: only update if source is newer or equal (late data protection)
            update_condition = f"source.{event_time} >= target.{event_time}"

            # Build update set (all columns except keys)
            update_set = {c: f"source.{c}" for c in df.columns if c not in keys}

            silver_table.alias("target").merge(
                df.alias("source"),
                merge_condition
            ).whenMatchedUpdate(
                condition=update_condition,
                set=update_set
            ).whenNotMatchedInsertAll().execute()

            logger.info(f"MERGE completed for {topic} (late data protected)")
        else:
            # First run or full refresh - create/overwrite table
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new Silver table for {topic}")

    def process_topic(self, topic: str, full_refresh: bool = False) -> Dict:
        """Process a single topic: read Bronze -> dedup -> MERGE to Silver -> update watermark."""
        logger.info(f"=== Processing {topic} (full_refresh={full_refresh}) ===")

        # 1. Read Bronze (incremental slice based on _ingest_ts watermark)
        start, end = os.getenv("BACKFILL_START"), os.getenv("BACKFILL_END")
        if bool(start) != bool(end) or (start and (start > end or full_refresh)):
            raise ValueError("Backfill requires an ordered date range and incremental MERGE")
        bronze_df = self.read_bronze(topic, incremental=not (full_refresh or start))
        if start:
            event_date = F.to_date(self.event_time_cols[topic])
            bronze_df = bronze_df.filter(event_date.between(start, end))
        bronze_count = bronze_df.count()

        if bronze_count == 0:
            logger.info(f"No data in Bronze {topic}, skipping")
            return {"topic": topic, "bronze_count": 0, "silver_count": 0, "duplicates_removed": 0}

        # 2. Capture max _ingest_ts from THIS Bronze slice BEFORE dedupe
        # This is the watermark boundary for this slice
        if "_ingest_ts" in bronze_df.columns and bronze_df.count() > 0:
            max_ingest_row = bronze_df.agg(F.max("_ingest_ts")).collect()[0][0]
            max_ingest_ts = max_ingest_row
        else:
            max_ingest_ts = None

        # 3. Deduplicate (uses event_time for ordering)
        from batch.silver_quarantine import SilverQuarantine, validated_rows
        valid, rejected = validated_rows(bronze_df, topic)
        rejected_count = rejected.count()
        if rejected_count:
            quarantine = SilverQuarantine()
            quarantine.spark = self.spark
            quarantine.write_quarantine(self.add_silver_metadata(rejected, topic), topic)
        deduped_df = self.deduplicate(valid, topic)
        deduped_count = deduped_df.count()
        duplicates_removed = bronze_count - rejected_count - deduped_count

        # 4. Add Silver metadata
        silver_df = self.add_silver_metadata(deduped_df, topic)

        # 5. MERGE to Silver
        self.merge_to_silver(silver_df, topic, full_refresh=full_refresh)

        # 6. ONLY AFTER successful MERGE: update watermark with max _ingest_ts from this slice
        if max_ingest_ts is not None and not start:
            self.update_watermark(topic, max_ingest_ts)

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
            "duplicates_removed": bronze_count - rejected_count - deduped_count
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