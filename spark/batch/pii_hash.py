#!/usr/bin/env python3
"""
StreamForge PII Hashing - Salted SHA-256 for PII fields (email, phone, bank_id).
Applied in Silver layer, verified in Gold layer.
"""

import os
import sys
import logging
import hashlib
import json
from typing import Dict, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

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

# Salt for SHA-256 hashing - MUST be set via environment variable
PII_SALT = os.getenv("PII_SALT")
if not PII_SALT:
    raise ValueError("PII_SALT environment variable must be set. Example: export PII_SALT='your-salt-here'")


def hash_pii(value: str, salt: str = PII_SALT) -> str:
    """Hash PII value with salted SHA-256."""
    if value is None:
        return None
    combined = f"{salt}:{value}"
    return hashlib.sha256(combined.encode()).hexdigest()


# Register UDF
hash_pii_udf = F.udf(hash_pii, StringType())


class PIIHasher:
    """Applies PII hashing to Silver tables and verifies in Gold."""

    def __init__(self, app_name: str = "streamforge-pii-hash"):
        self.app_name = app_name
        self.spark = None

        # PII fields per table (from schema)
        self.pii_fields = {
            'customers': ['email', 'phone'],
            'sellers': ['email', 'phone', 'bank_account'],
            # products, orders, order_items, payments, refunds, seller_verification - no PII
        }

    def create_spark_session(self) -> SparkSession:
        s3_config = get_s3_config()
        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )
        self.spark.sparkContext.setLogLevel("WARN")
        return self.spark

    def read_silver(self, topic: str) -> DataFrame:
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"
        try:
            return self.spark.read.format("delta").load(table_path)
        except Exception as e:
            logger.warning(f"Could not read Silver {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def read_gold(self, table_name: str) -> DataFrame:
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"
        try:
            return self.spark.read.format("delta").load(table_path)
        except Exception as e:
            logger.warning(f"Could not read Gold {table_name}: {e}")
            return self.spark.createDataFrame([], [])

    def hash_silver_pii(self, topic: str) -> DataFrame:
        """Apply PII hashing to Silver table."""
        if topic not in self.pii_fields:
            logger.info(f"No PII fields defined for {topic}, skipping")
            return self.read_silver(topic)

        df = self.read_silver(topic)
        if df.count() == 0:
            logger.info(f"No data in Silver {topic}")
            return df

        pii_cols = self.pii_fields[topic]
        logger.info(f"Hashing PII fields for {topic}: {pii_cols}")

        for col in pii_cols:
            if col in df.columns:
                df = df.withColumn(f"{col}_hashed", hash_pii_udf(F.col(col))) \
                       .withColumn(col, F.col(f"{col}_hashed")) \
                       .drop(f"{col}_hashed")
                logger.info(f"  Hashed {col}")

        return df

    def verify_gold_no_raw_pii(self) -> Dict:
        """Verify no raw PII exists in Gold dimension tables."""
        logger.info("=== Verifying Gold has no raw PII ===")
        results = {}

        # Check dim_customer
        customer_df = self.read_gold("dim_customer")
        if customer_df.count() > 0:
            for col in ['email', 'phone']:
                if col in customer_df.columns:
                    # Check if values look like hashed (64 hex chars) vs raw
                    sample = customer_df.select(col).limit(100).collect()
                    all_hashed = all(
                        row[col] is None or (isinstance(row[col], str) and len(row[col]) == 64 and all(c in '0123456789abcdef' for c in row[col]))
                        for row in sample
                    )
                    results[f"dim_customer_{col}_hashed"] = all_hashed
                    logger.info(f"  dim_customer.{col}: {'HASHED' if all_hashed else 'RAW'}")

        # Check dim_seller
        seller_df = self.read_gold("dim_seller")
        if seller_df.count() > 0:
            for col in ['email', 'phone', 'bank_account']:
                if col in seller_df.columns:
                    sample = seller_df.select(col).limit(100).collect()
                    all_hashed = all(
                        row[col] is None or (isinstance(row[col], str) and len(row[col]) == 64 and all(c in '0123456789abcdef' for c in row[col]))
                        for row in sample
                    )
                    results[f"dim_seller_{col}_hashed"] = all_hashed
                    logger.info(f"  dim_seller.{col}: {'HASHED' if all_hashed else 'RAW'}")

        # Check fact tables don't have PII columns
        fact_orders = self.read_gold("fact_orders")
        pii_in_fact = [c for c in ['email', 'phone', 'bank_account'] if c in fact_orders.columns]
        results["fact_orders_no_pii"] = len(pii_in_fact) == 0
        logger.info(f"  fact_orders PII columns: {pii_in_fact if pii_in_fact else 'None'}")

        fact_payments = self.read_gold("fact_payments")
        pii_in_fact = [c for c in ['email', 'phone', 'bank_account'] if c in fact_payments.columns]
        results["fact_payments_no_pii"] = len(pii_in_fact) == 0
        logger.info(f"  fact_payments PII columns: {pii_in_fact if pii_in_fact else 'None'}")

        return results

    def write_silver_pii_hashed(self, topic: str) -> None:
        """Write PII-hashed data back to Silver (overwrites with hashed values)."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"

        hashed_df = self.hash_silver_pii(topic)
        if hashed_df.count() > 0:
            logger.info(f"Writing PII-hashed Silver {topic} to {table_path}")
            hashed_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

    def run(self, topics: List[str] = None) -> Dict:
        """Run PII hashing on Silver and verification on Gold."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(self.pii_fields.keys())

        logger.info("=== Hashing PII in Silver ===")
        for topic in topics:
            self.write_silver_pii_hashed(topic)

        logger.info("=== Verifying Gold has no raw PII ===")
        results = self.verify_gold_no_raw_pii()

        # Save results
        import json
        os.makedirs("/opt/data/evidence", exist_ok=True)
        with open("/opt/data/evidence/pii_verification.json", "w") as f:
            json.dump(results, f, indent=2)

        all_passed = all(results.values()) if results else False
        logger.info(f"\nPII Verification: {'PASSED' if all_passed else 'FAILED'}")
        for k, v in results.items():
            logger.info(f"  {k}: {v}")

        if not all_passed:
            sys.exit(1)


def main():
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge PII Hashing")
    parser.add_argument("--topics", nargs="+", help="Specific topics to hash (default: all with PII)")

    args = parser.parse_args()

    hasher = PIIHasher()

    try:
        hasher.run(args.topics)
    except Exception as e:
        logger.error(f"PII hashing failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()