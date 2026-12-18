#!/usr/bin/env python3
"""
StreamForge PII Hashing - Salted SHA-256 for PII fields (email, phone, bank_id).
Applied in Silver layer, verified in Gold layer.
"""

import os
import json
import sys
import logging
import hashlib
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

        for topic, dimension in (("customers", "dim_customer"), ("sellers", "dim_seller")):
            for table, df in ((topic, self.read_silver(topic)), (dimension, self.read_gold(dimension))):
                fields = self.pii_fields[topic]
                violations = df.agg(
                    F.count("*").alias("rows"),
                    *(F.count(F.when(~F.col(c).rlike("^[0-9a-f]{64}$"), 1)).alias(c)
                      for c in fields)
                ).first()
                for field in fields:
                    results[f"{table}_{field}_hashed"] = violations.rows > 0 and violations[field] == 0

        for table in ("fact_orders", "fact_payments", "fact_refunds", "fact_seller_verification"):
            results[f"{table}_no_pii"] = not set(self.read_gold(table).columns).intersection(
                self.pii_fields["sellers"]
            )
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

    def run(self, topics: List[str] = None, verify_only: bool = False) -> Dict:
        """Run PII hashing on Silver and verification on Gold."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(self.pii_fields.keys())

        logger.info("=== Hashing PII in Silver ===")
        for topic in ([] if verify_only else topics):
            self.write_silver_pii_hashed(topic)

        logger.info("=== Verifying Gold has no raw PII ===")
        results = self.verify_gold_no_raw_pii()

        # Save results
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

    parser.add_argument("--verify-only", action="store_true", help="Scan Silver and Gold without rewriting data")
    args = parser.parse_args()

    hasher = PIIHasher()

    try:
        hasher.run(args.topics, verify_only=args.verify_only)
    except Exception as e:
        logger.error(f"PII hashing failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()