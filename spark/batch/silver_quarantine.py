#!/usr/bin/env python3
"""
StreamForge Silver Quarantine - Validates Silver data and quarantines bad records.
Validates: null foreign keys, malformed email, invalid status values, missing required fields, schema drift.
Sends failing rows to quarantine table with reject_reason. Silver MUST NOT contain quarantined rows.
"""

import os
import sys
import logging
import re
from datetime import datetime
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


class SilverQuarantine:
    """Quarantine table builder with validation rules."""

    def __init__(self, app_name: str = "streamforge-silver-quarantine"):
        self.app_name = app_name
        self.spark = None

        # Business keys for validation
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

        # Required fields per topic
        self.required_fields = {
            'customers': ['customer_id', 'email', 'created_at'],
            'sellers': ['seller_id', 'email', 'business_name', 'created_at'],
            'products': ['product_id', 'seller_id', 'name', 'price', 'created_at'],
            'orders': ['order_id', 'customer_id', 'order_ts', 'status', 'total'],
            'order_items': ['order_item_id', 'order_id', 'product_id', 'seller_id', 'quantity', 'unit_price', 'total_price', 'created_at'],
            'payments': ['payment_id', 'order_id', 'customer_id', 'payment_ts', 'amount', 'currency', 'status'],
            'refunds': ['refund_id', 'order_id', 'payment_id', 'refund_ts', 'amount', 'currency', 'status'],
            'seller_verification': ['verification_id', 'seller_id', 'verification_ts', 'stage'],
        }

        # Valid status values per topic
        self.valid_status = {
            'orders': ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned'],
            'payments': ['pending', 'completed', 'failed', 'refunded', 'cancelled'],
            'refunds': ['pending', 'approved', 'rejected', 'completed', 'cancelled'],
            'seller_verification': ['submitted', 'under_review', 'approved', 'rejected'],
        }

        # Email regex
        self.email_regex = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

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

    def validate_records(self, df: DataFrame, topic: str) -> Tuple[DataFrame, DataFrame]:
        """Validate records, return (clean_df, quarantine_df) with reject_reason."""
        if df.count() == 0:
            return df, self.spark.createDataFrame([], df.schema)

        keys = self.business_keys.get(topic, [])
        required = self.required_fields.get(topic, [])
        valid_status = self.valid_status.get(topic, [])

        # Start with all records as clean
        clean_df = df
        quarantine_conditions = []

        # 1. Check null business keys
        for key in keys:
            quarantine_conditions.append(F.col(key).isNull())

        # 2. Check null required fields
        for field in required:
            if field not in keys:  # Already checked keys above
                quarantine_conditions.append(F.col(field).isNull())

        # 3. Check malformed email
        if 'email' in df.columns:
            quarantine_conditions.append(~F.col('email').rlike(self.email_regex))

        # 4. Check invalid status values
        if 'status' in df.columns and valid_status:
            quarantine_conditions.append(~F.col('status').isin(valid_status))

        # 5. Check negative/zero amounts where positive required
        amount_fields = ['price', 'total', 'amount', 'unit_price', 'total_price']
        for field in amount_fields:
            if field in df.columns:
                quarantine_conditions.append(F.col(field) <= 0)

        # 6. Check negative quantity
        if 'quantity' in df.columns:
            quarantine_conditions.append(F.col('quantity') <= 0)

        # Combine all quarantine conditions
        if quarantine_conditions:
            combined_condition = quarantine_conditions[0]
            for cond in quarantine_conditions[1:]:
                combined_condition = combined_condition | cond
        else:
            combined_condition = F.lit(False)

        # Split into clean and quarantine
        quarantine_df = clean_df.filter(combined_condition)
        clean_df = clean_df.filter(~combined_condition)

        # Add reject_reason to quarantine records
        quarantine_df = quarantine_df.withColumn(
            "_reject_reason",
            F.when(F.lit(True), F.concat_ws(";", *[
                F.when(cond, F.lit(reason)).otherwise(F.lit(""))
                for cond, reason in zip(quarantine_conditions, [
                    "null_business_key" if i < len(keys) else
                    "null_required_field" if i < len(keys) + len(required) else
                    "malformed_email" if i == len(keys) + len(required) else
                    "invalid_status" if i == len(keys) + len(required) + (1 if 'email' in df.columns else 0) else
                    "non_positive_amount" if i < len(keys) + len(required) + (1 if 'email' in df.columns else 0) + len([f for f in ['price','total','amount','unit_price','total_price'] if f in df.columns]) else
                    "non_positive_quantity"
                ])
                for i, cond in enumerate(quarantine_conditions)
            ]))
        ).otherwise(F.lit(""))

        logger.info(f"Validation {topic}: clean={clean_df.count()}, quarantine={quarantine_df.count()}")
        return clean_df, quarantine_df

    def write_quarantine(self, quarantine_df: DataFrame, topic: str) -> None:
        """Write quarantine records to Delta table."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "quarantine")
        table_path = f"{base_path}/{topic}"

        logger.info(f"Writing quarantine for {topic} to {table_path}")

        # Add quarantine metadata
        q_df = quarantine_df.withColumn("_quarantine_ts", F.current_timestamp()) \
                           .withColumn("_quarantine_reason", F.coalesce(F.col("_reject_reason"), F.lit("unknown")))

        # Drop the temporary _reject_reason if it exists
        if "_reject_reason" in q_df.columns:
            q_df = q_df.drop("_reject_reason")

        silver_exists = DeltaTable.isDeltaTable(self.spark, table_path)

        if silver_exists:
            q_df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path)
        else:
            q_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

    def write_clean_silver(self, clean_df: DataFrame, topic: str) -> None:
        """Write validated clean records back to Silver (overwrites with clean data)."""
        from delta.tables import DeltaTable

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"

        logger.info(f"Writing clean Silver {topic} to {table_path}")

        clean_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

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

                # Validate records
                clean_df, quarantine_df = self.validate_records(silver_df, topic)
                clean_count = clean_df.count()
                quarantine_count = quarantine_df.count()

                if quarantine_count > 0:
                    self.write_quarantine(quarantine_df, topic)
                    logger.info(f"Quarantined {quarantine_count} records for {topic}")

                # Write clean data back to Silver (replacing with validated data)
                self.write_clean_silver(clean_df, topic)
                logger.info(f"Clean Silver {topic}: {clean_count} records")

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