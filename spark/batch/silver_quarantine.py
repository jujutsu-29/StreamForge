#!/usr/bin/env python3
"""
StreamForge Silver Quarantine - Validation rules for Silver MERGE.
Validates: null business keys, malformed email, invalid status values, missing required fields, non-positive amounts.
Sends failing rows to quarantine table with reject_reason.
Silver MERGE writes only valid rows; quarantine takes invalid ones in the same job.
"""

import os
import sys
import logging
from typing import Dict, List, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, StructType, StructField, BooleanType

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


# Email regex constant - accepts both raw emails and SHA256 hashes (64 hex chars)
EMAIL_RE = r'^(?:[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[a-f0-9]{64})$'


def build_validation_rules(df: DataFrame, topic: str, business_keys: Dict[str, List[str]],
                           required_fields: Dict[str, List[str]], valid_status: Dict[str, List[str]]) -> Tuple[List[F.Column], List[str]]:
    """
    Build validation conditions with named rules.
    Returns (list_of_conditions, list_of_reason_names) in same order.
    """
    keys = business_keys.get(topic, [])
    required = required_fields.get(topic, [])
    status_vals = valid_status.get(topic, [])

    conditions = []
    reasons = []

    # 1. Null business keys
    for key in keys:
        if key in df.columns:
            conditions.append(F.col(key).isNull())
            reasons.append("null_business_key")

    # 2. Null required fields (excluding business keys already checked)
    for field in required:
        if field not in keys and field in df.columns:
            conditions.append(F.col(field).isNull())
            reasons.append("null_required_field")

    # 3. Malformed email
    if 'email' in df.columns:
        conditions.append(~F.col('email').rlike(EMAIL_RE))
        reasons.append("malformed_email")

    # 5. Invalid status values
    if 'status' in df.columns and status_vals:
        conditions.append(~F.col('status').isin(status_vals))
        reasons.append("invalid_status")

    # 6. Non-positive amounts (only check if field is not null)
    amount_fields = ['price', 'total', 'amount', 'unit_price', 'total_price', 'base_price', 'line_total']
    for field in amount_fields:
        if field in df.columns:
            conditions.append(F.col(field).isNotNull() & (F.col(field) <= 0))
            reasons.append("non_positive_amount")

    # 7. Non-positive quantity
    if 'quantity' in df.columns:
        conditions.append(F.col('quantity').isNotNull() & (F.col('quantity') <= 0))
        reasons.append("non_positive_quantity")

    return conditions, reasons


def split_valid_invalid(df: DataFrame, conditions: List[F.Column], reasons: List[str]) -> Tuple[DataFrame, DataFrame]:
    """Split DataFrame into valid and invalid with reject_reason."""
    if not conditions:
        return df, df.spark.createDataFrame([], df.schema)

    # Build combined condition
    combined = conditions[0]
    for cond in conditions[1:]:
        combined = combined | cond

    # Split
    invalid = df.filter(combined)
    valid = df.filter(~combined)

    # Add reject_reason to invalid records
    if invalid.count() > 0:
        reason_exprs = [
            F.when(cond, F.lit(reason)).otherwise(F.lit(""))
            for cond, reason in zip(conditions, reasons)
        ]
        invalid = invalid.withColumn(
            "_reject_reason",
            F.concat_ws(";", *reason_exprs)
        )
    else:
        invalid = invalid.withColumn("_reject_reason", F.lit(""))

    return valid, invalid


# Rule constants for unit testing
EMAIL_RE = r'^(?:[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}|[a-f0-9]{64})$'

BUSINESS_KEYS = {
    'customers': ['customer_id'],
    'sellers': ['seller_id'],
    'products': ['product_id'],
    'orders': ['order_id'],
    'order_items': ['order_item_id'],
    'payments': ['payment_id'],
    'refunds': ['refund_id'],
    'seller_verification': ['verification_id'],
}

# Only truly required fields (business keys + truly non-nullable fields)
# Must match actual Silver table column names and have data
REQUIRED_FIELDS = {
    'customers': ['customer_id', 'email'],
    'sellers': ['seller_id', 'email'],
    'products': ['product_id', 'name', 'base_price'],
    'orders': ['order_id', 'status', 'total'],
    'order_items': ['order_item_id', 'order_id', 'product_id', 'quantity', 'unit_price'],
    'payments': ['payment_id', 'order_id', 'amount', 'currency', 'status'],
    'refunds': ['refund_id', 'order_id', 'amount', 'currency', 'status'],
    'seller_verification': ['verification_id', 'seller_id', 'status'],
}

VALID_STATUS = {
    'orders': ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned'],
    'payments': ['pending', 'completed', 'failed', 'refunded', 'cancelled'],
    'refunds': ['pending', 'approved', 'rejected', 'completed', 'cancelled'],
    'seller_verification': ['submitted', 'under_review', 'approved', 'rejected', 'document_checked'],
}


class SilverQuarantine:
    """Quarantine validation rules for Silver MERGE."""

    def __init__(self, app_name: str = "streamforge-silver-quarantine"):
        self.app_name = app_name
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        s3_config = get_s3_config()
        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return self.spark

    def read_silver(self, topic: str) -> DataFrame:
        """Read Silver Delta table (already merged, before quarantine)."""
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

    def validate_and_split(self, df: DataFrame, topic: str) -> Tuple[DataFrame, DataFrame]:
        """Validate records, return (clean_df, quarantine_df) with reject_reason."""
        if df.count() == 0:
            return df, self.spark.createDataFrame([], df.schema)

        conditions, reasons = build_validation_rules(
            df, topic, BUSINESS_KEYS, REQUIRED_FIELDS, VALID_STATUS
        )
        return split_valid_invalid(df, conditions, reasons)

    def write_quarantine(self, quarantine_df: DataFrame, topic: str) -> None:
        """Write quarantine records to Delta table with idempotent MERGE."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "quarantine")
        table_path = f"{base_path}/{topic}"

        logger.info(f"Writing quarantine for {topic} to {table_path}")

        # Add quarantine metadata
        q_df = quarantine_df.withColumn("_quarantine_ts", F.current_timestamp()) \
                           .withColumn("_quarantine_reason", F.coalesce(F.col("_reject_reason"), F.lit("unknown")))

        if "_reject_reason" in q_df.columns:
            q_df = q_df.drop("_reject_reason")

        # Idempotent MERGE on (topic, business key, _kafka_offset) - always MERGE
        keys = BUSINESS_KEYS.get(topic, [])
        if not keys:
            logger.warning(f"No business keys for {topic}, using append (no MERGE possible)")
            q_df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
            return

        merge_condition = " AND ".join([
            f"t.{k} = s.{k}" for k in keys
        ] + ["t._kafka_offset = s._kafka_offset", "t._kafka_topic = s._kafka_topic"])

        if DeltaTable.isDeltaTable(self.spark, table_path):
            target = DeltaTable.forPath(self.spark, table_path)
            target.alias("t").merge(
                q_df.alias("s"),
                merge_condition
            ).whenNotMatchedInsertAll().execute()
        else:
            q_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

        logger.info(f"Quarantined {quarantine_df.count()} records for {topic}")

    def run(self, topics: List[str] = None) -> List[Dict]:
        """Run quarantine validation for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        results = []
        for topic in topics:
            try:
                logger.info(f"=== Quarantine validation for {topic} ===")

                silver_df = self.read_silver(topic)
                if silver_df.count() == 0:
                    logger.info(f"No Silver data for {topic}, skipping")
                    results.append({"topic": topic, "silver_count": 0, "clean_count": 0, "quarantine_count": 0})
                    continue

                # Validate and split
                clean_df, quarantine_df = self.validate_and_split(silver_df, topic)
                clean_count = clean_df.count()
                quarantine_count = quarantine_df.count()

                if quarantine_count > 0:
                    self.write_quarantine(quarantine_df, topic)
                    logger.info(f"Quarantined {quarantine_count} records for {topic}")

                # NOTE: Silver MERGE (in silver_build.py) should ONLY write valid rows.
                # This quarantine step runs AFTER silver_build and captures any bad records
                # that slipped through, OR can be run standalone for audit.
                # The Silver table should already contain only clean data from silver_build.

                logger.info(f"Silver {topic}: clean={clean_count}, quarantined={quarantine_count}")

                results.append({
                    "topic": topic,
                    "silver_count": silver_df.count(),
                    "clean_count": clean_count,
                    "quarantine_count": quarantine_count
                })

            except Exception as e:
                logger.error(f"Failed quarantine for {topic}: {e}", exc_info=True)
                results.append({"topic": topic, "error": str(e)})

        # Summary
        logger.info("=== Quarantine Summary ===")
        total_silver = sum(r.get("silver_count", 0) for r in results)
        total_clean = sum(r.get("clean_count", 0) for r in results)
        total_quarantine = sum(r.get("quarantine_count", 0) for r in results)
        logger.info(f"Total: Silver={total_silver}, Clean={total_clean}, Quarantined={total_quarantine}")

        for r in results:
            if "error" in r:
                logger.error(f"  {r['topic']}: ERROR - {r['error']}")
            else:
                logger.info(f"  {r['topic']}: Silver={r['silver_count']}, Clean={r['clean_count']}, Quarantine={r['quarantine_count']}")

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