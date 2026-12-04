#!/usr/bin/env python3
"""
StreamForge Silver Reconciliation - Bronze to Silver verification.
Compares Bronze and Silver counts, validates deduplication logic.
"""

import os
import sys
import json
import logging
from datetime import datetime
from typing import Dict, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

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


class SilverReconciliation:
    """Reconciliation between Bronze and Silver layers."""

    def __init__(self, app_name: str = "streamforge-silver-recon"):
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

    def read_quarantine(self, topic: str) -> DataFrame:
        """Read Quarantine Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "quarantine")
        table_path = f"{base_path}/{topic}"

        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Quarantine {topic}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Quarantine {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def calculate_expected_silver(self, bronze_df: DataFrame, topic: str) -> int:
        """Calculate expected Silver count after deduplication."""
        keys = self.business_keys.get(topic, [])

        if not keys:
            return bronze_df.count()

        # Count distinct business keys
        distinct_count = bronze_df.select(*keys).distinct().count()
        return distinct_count

    def verify_deduplication(self, bronze_df: DataFrame, silver_df: DataFrame, topic: str) -> Dict:
        """Verify deduplication logic matches expectations."""
        keys = self.business_keys.get(topic, [])

        if not keys:
            return {"status": "SKIPPED", "reason": "No business keys defined"}

        bronze_count = bronze_df.count()
        silver_count = silver_df.count()
        expected_silver = self.calculate_expected_silver(bronze_df, topic)

        # Check for duplicates in Silver
        silver_dup_check = silver_df.groupBy(*keys).count().filter(F.col("count") > 1)
        silver_duplicates = silver_dup_check.count()

        match = silver_count == expected_silver
        no_silver_dupes = silver_duplicates == 0

        result = {
            "topic": topic,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "expected_silver": expected_silver,
            "count_match": match,
            "silver_duplicates": silver_duplicates,
            "no_silver_dupes": no_silver_dupes,
            "status": "PASS" if (match and no_silver_dupes) else "FAIL"
        }

        if not match:
            result["diff"] = silver_count - expected_silver
        if silver_duplicates > 0:
            result["dup_details"] = silver_dup_check.limit(10).collect()

        return result

    def generate_report(self, results: List[Dict]) -> Dict:
        """Generate reconciliation report."""
        report = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "topics": {},
            "summary": {
                "total_bronze": 0,
                "total_silver": 0,
                "total_expected_silver": 0,
                "topics_passed": 0,
                "topics_failed": 0,
                "topics_skipped": 0,
            }
        }

        for result in results:
            topic = result["topic"]
            report["topics"][topic] = result

            if result["status"] == "PASS":
                report["summary"]["topics_passed"] += 1
            elif result["status"] == "FAIL":
                report["summary"]["topics_failed"] += 1
            else:
                report["summary"]["topics_skipped"] += 1

            report["summary"]["total_bronze"] += result.get("bronze_count", 0)
            report["summary"]["total_silver"] += result.get("silver_count", 0)
            report["summary"]["total_expected_silver"] += result.get("expected_silver", 0)

        return report

    def save_report(self, report: Dict, output_path: str = "/opt/data/reconciliation/silver_reconciliation.json"):
        """Save reconciliation report to file."""
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w') as f:
            json.dump(report, f, indent=2)
        logger.info(f"Reconciliation report saved to {output_path}")

    def run(self, topics: List[str] = None) -> List[Dict]:
        """Run reconciliation for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        results = []
        for topic in topics:
            logger.info(f"=== Reconciling {topic} ===")

            bronze_df = self.read_bronze(topic)
            silver_df = self.read_silver(topic)
            quarantine_df = self.read_quarantine(topic)

            if bronze_df.count() == 0:
                logger.info(f"No Bronze data for {topic}, skipping")
                results.append({"topic": topic, "status": "SKIPPED", "reason": "No Bronze data"})
                continue

            result = self.verify_deduplication(bronze_df, silver_df, topic)
            result["quarantine_count"] = quarantine_df.count()

            status_icon = "✅" if result["status"] == "PASS" else ("⚠️" if result["status"] == "SKIPPED" else "❌")
            logger.info(f"{status_icon} {topic}: Bronze={result['bronze_count']}, Silver={result['silver_count']}, Expected={result.get('expected_silver', 'N/A')}, Status={result['status']}")

            results.append(result)

        # Generate and save report
        report = self.generate_report(results)
        self.save_report(report)

        # Overall status
        logger.info(f"\n=== Summary ===")
        logger.info(f"Total Bronze: {report['summary']['total_bronze']}")
        logger.info(f"Total Silver: {report['summary']['total_silver']}")
        logger.info(f"Total Expected Silver: {report['summary']['total_expected_silver']}")
        logger.info(f"Topics Passed: {report['summary']['topics_passed']}")
        logger.info(f"Topics Failed: {report['summary']['topics_failed']}")
        logger.info(f"Topics Skipped: {report['summary']['topics_skipped']}")

        if report["summary"]["topics_failed"] == 0:
            logger.info("\n✅ RECONCILIATION PASSED")
        else:
            logger.info("\n❌ RECONCILIATION FAILED")

        return results


def main():
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge Silver Reconciliation")
    parser.add_argument("--topics", nargs="+", help="Specific topics to process (default: all)")

    args = parser.parse_args()

    recon = SilverReconciliation()

    try:
        results = recon.run(args.topics)
        failed = [r for r in results if r.get("status") == "FAIL"]
        if failed:
            sys.exit(1)
    except Exception as e:
        logger.error(f"Reconciliation failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()