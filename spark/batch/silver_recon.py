#!/usr/bin/env python3
"""
StreamForge Silver Reconciliation - Full pipeline verification per run.
Compares: source (generated CSV) -> Bronze -> Silver -> Gold -> Quarantine.
Requires exact publication, deduplication and Gold business counts.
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
    """Full pipeline reconciliation per run."""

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

    def read_source(self, topic: str) -> int:
        """Read generated CSV count for source."""
        csv_path = f"/opt/data/generated/{topic}.csv"
        if topic == 'seller_verification':
            csv_path = "/opt/data/generated/seller_verifications.csv"

        try:
            df = self.spark.read.option("header", "true").csv(csv_path)
            # The producer omits explicit duplicate-marker rows.
            if "_is_duplicate" in df.columns:
                df = df.filter(~F.coalesce(F.col("_is_duplicate").cast("boolean"), F.lit(False)))
            count = df.count()
            logger.info(f"Source {topic}: {count} records")
            return count
        except Exception as e:
            logger.warning(f"Could not read source {topic}: {e}")
            return 0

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

    def read_gold(self, table_name: str) -> DataFrame:
        """Read Gold Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"

        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Gold {table_name}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Gold {table_name}: {e}")
            return self.spark.createDataFrame([], [])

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

        from batch.silver_quarantine import validated_rows
        bronze_df, _ = validated_rows(bronze_df, topic)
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

    def verify_full_pipeline(self, topic: str, source_count: int, bronze_df: DataFrame,
                              silver_df: DataFrame, gold_df: DataFrame, quarantine_df: DataFrame) -> Dict:
        """Compare the generated batch with its Kafka offsets and all persisted business keys."""
        bronze_count = bronze_df.count()
        silver_count = silver_df.count()
        gold_count = gold_df.count()
        quarantine_count = quarantine_df.count()
        expected_silver = self.calculate_expected_silver(bronze_df, topic)

        # Bronze retains earlier runs. Only compare this publication with source.
        offsets = os.getenv("KAFKA_STARTING_OFFSETS", "")
        saved = "/opt/data/generated/kafka_offsets.json"
        if not offsets and os.path.isfile(saved):
            with open(saved) as stream:
                offsets = stream.read()
        if offsets.startswith("{"):
            start = json.loads(offsets)[topic]
            lower_bounds = self.spark.createDataFrame(
                [(int(k), int(v)) for k, v in start.items()], ["_kafka_partition", "_start"]
            )
            published = bronze_df.join(F.broadcast(lower_bounds), "_kafka_partition").filter(
                F.col("_kafka_offset") >= F.col("_start")
            ).count()
        else:
            published = bronze_count
        bronze_delta = published - source_count
        silver_delta = silver_count - expected_silver
        orphan_count = 0
        if topic == "order_items":
            # Items for rejected orders stay in Silver but cannot roll up into Gold.
            orphan_count = silver_df.join(self.read_silver("orders").select("order_id"),
                                          "order_id", "left_anti").count()
            gold_count = gold_df.agg(F.sum("line_item_count")).first()[0] or 0
        elif topic in ("customers", "sellers"):
            key = self.business_keys[topic][0]
            gold_count = gold_df.filter(F.col("is_current") & (F.col(key) != "UNKNOWN")).count()
        gold_delta = silver_count - gold_count - orphan_count
        bronze_delta_pct = abs(bronze_delta) / max(source_count, 1)
        silver_delta_pct = abs(silver_delta) / max(expected_silver, 1)
        bronze_ok = source_count > 0 and bronze_delta == 0
        from batch.silver_quarantine import validated_rows
        _, rejected = validated_rows(bronze_df, topic)
        quarantine_ok = rejected.count() == quarantine_count
        silver_ok = silver_delta == 0

        return {
            "topic": topic,
            "source": source_count,
            "bronze": bronze_count,
            "published": published,
            "silver": silver_count,
            "expected_silver": expected_silver,
            "gold": gold_count,
            "quarantine": quarantine_count,
            "bronze_delta": bronze_delta,
            "bronze_delta_pct": round(bronze_delta_pct * 100, 2),
            "silver_delta": silver_delta,
            "silver_delta_pct": round(silver_delta_pct * 100, 2),
            "excluded_order_items": orphan_count,
            "gold_delta": gold_delta,
            "bronze_ok": bronze_ok,
            "silver_ok": silver_ok,
            "quarantine_ok": quarantine_ok,
            "status": "PASS" if (bronze_ok and silver_ok and quarantine_ok and gold_delta == 0) else "FAIL"
        }

    def generate_report(self, dedup_results: List[Dict], pipeline_results: List[Dict]) -> Dict:
        """Generate full reconciliation report."""
        report = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "tolerance_pct": 0,
            "deduplication": {},
            "pipeline": {},
            "summary": {
                "total_source": 0,
                "total_bronze": 0,
                "total_silver": 0,
                "total_gold": 0,
                "total_quarantine": 0,
                "topics_passed": 0,
                "topics_failed": 0,
                "topics_skipped": 0,
            }
        }

        for result in dedup_results:
            topic = result["topic"]
            report["deduplication"][topic] = result

        for result in pipeline_results:
            topic = result["topic"]
            report["pipeline"][topic] = result

            report["summary"]["total_source"] += result.get("source", 0)
            report["summary"]["total_bronze"] += result.get("bronze", 0)
            report["summary"]["total_silver"] += result.get("silver", 0)
            report["summary"]["total_gold"] += result.get("gold", 0)
            report["summary"]["total_quarantine"] += result.get("quarantine", 0)

            passed = result["status"] == report["deduplication"][topic]["status"] == "PASS"
            report["summary"]["topics_passed" if passed else "topics_failed"] += 1

        return report

    def save_report(self, report: Dict, output_path: str = "/opt/data/reconciliation/silver_reconciliation.json"):
        """Save reconciliation report to file."""
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w') as f:
            json.dump(report, f, indent=2, default=str)
        logger.info(f"Reconciliation report saved to {output_path}")

    def run(self, topics: List[str] = None) -> List[Dict]:
        """Run reconciliation for all or specified topics."""
        if not self.spark:
            self.create_spark_session()

        if topics is None:
            topics = list(TOPIC_SCHEMAS.keys())

        dedup_results = []
        pipeline_results = []

        for topic in topics:
            logger.info(f"=== Reconciling {topic} ===")

            source_count = self.read_source(topic)
            bronze_df = self.read_bronze(topic)
            silver_df = self.read_silver(topic)
            quarantine_df = self.read_quarantine(topic)

            # Map topic to Gold table
            gold_table_map = {
                'customers': 'dim_customer',
                'sellers': 'dim_seller',
                'products': 'dim_product',
                'orders': 'fact_orders',
                'order_items': 'fact_orders',
                'payments': 'fact_payments',
                'refunds': 'fact_refunds',
                'seller_verification': 'fact_seller_verification',
            }
            gold_table = gold_table_map.get(topic, '')
            gold_df = self.read_gold(gold_table) if gold_table else self.spark.createDataFrame([], [])

            if bronze_df.count() == 0:
                logger.info(f"No Bronze data for {topic}, skipping")
                dedup_results.append({"topic": topic, "status": "SKIPPED", "reason": "No Bronze data"})
                pipeline_results.append({"topic": topic, "source": source_count, "bronze": 0, "silver": 0, "gold": 0, "quarantine": 0, "status": "SKIPPED"})
                continue

            # Deduplication verification
            dedup_result = self.verify_deduplication(bronze_df, silver_df, topic)
            dedup_results.append(dedup_result)

            # Full pipeline verification
            pipeline_result = self.verify_full_pipeline(topic, source_count, bronze_df, silver_df, gold_df, quarantine_df)
            pipeline_results.append(pipeline_result)

            status_icon = "✅" if pipeline_result["status"] == "PASS" else ("⚠️" if pipeline_result["status"] == "SKIPPED" else "❌")
            logger.info(f"{status_icon} {topic}: source={pipeline_result['source']}, bronze={pipeline_result['bronze']}, silver={pipeline_result['silver']}, expected_silver={pipeline_result.get('expected_silver', 'N/A')}, gold={pipeline_result['gold']}, quarantine={pipeline_result['quarantine']}, status={pipeline_result['status']}, bronze_delta_pct={pipeline_result.get('bronze_delta_pct', 'N/A')}%, silver_delta_pct={pipeline_result.get('silver_delta_pct', 'N/A')}%")

        # Generate and save report
        report = self.generate_report(dedup_results, pipeline_results)
        self.save_report(report)

        # Overall status
        logger.info("\n=== Summary ===")
        logger.info(f"Total Source: {report['summary']['total_source']}")
        logger.info(f"Total Bronze: {report['summary']['total_bronze']}")
        logger.info(f"Total Silver: {report['summary']['total_silver']}")
        logger.info(f"Total Gold: {report['summary']['total_gold']}")
        logger.info(f"Total Quarantine: {report['summary']['total_quarantine']}")
        logger.info(f"Topics Passed: {report['summary']['topics_passed']}")
        logger.info(f"Topics Failed: {report['summary']['topics_failed']}")
        logger.info(f"Topics Skipped: {report['summary']['topics_skipped']}")

        if report["summary"]["topics_failed"] == 0:
            logger.info("\n✅ RECONCILIATION PASSED")
            return pipeline_results
        else:
            logger.info("\n❌ RECONCILIATION FAILED")
            sys.exit(1)


def main():
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge Silver Reconciliation")
    parser.add_argument("--topics", nargs="+", help="Specific topics to process (default: all)")

    args = parser.parse_args()

    recon = SilverReconciliation()

    try:
        recon.run(args.topics)
    except SystemExit:
        raise
    except Exception as e:
        logger.error(f"Reconciliation failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()