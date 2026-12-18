#!/usr/bin/env python3
"""
StreamForge Bronze Reconciliation - Kafka end offsets vs Bronze counts.
Compares Kafka end offsets (high watermarks) with Bronze Delta table counts per topic.
Exits non-zero on mismatch.
"""

import os
import sys
import json
import logging
from datetime import datetime
from typing import Dict

from pyspark.sql import SparkSession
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


def create_spark_session(app_name: str = "streamforge-bronze-reconcile") -> SparkSession:
    """Create Spark session with Delta Lake and S3 support."""
    s3_config = get_s3_config()

    spark = get_spark_session(
        app_name,
        **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
    )

    spark.sparkContext.setLogLevel("WARN")

    # Verify hadoop-aws is on classpath
    try:
        spark._jvm.org.apache.hadoop.fs.s3a.S3AFileSystem
        logger.info("S3A filesystem class found on classpath")
    except Exception as e:
        logger.warning(f"S3A filesystem class not found: {e}")

    return spark


def read_offset_counts(spark):
    """Validate the exact offset interval per Kafka partition for this publication."""
    ends = json.loads(os.environ["KAFKA_END_OFFSETS"])
    starts = json.loads(os.getenv("KAFKA_STARTING_OFFSETS") or "{}")
    path = "/opt/data/generated/kafka_offsets.json"
    if not starts and os.path.isfile(path):
        with open(path) as stream:
            starts = json.load(stream)
    expected, totals, distinct = {}, {}, {}
    for topic in TOPIC_SCHEMAS:
        bounds = [(int(k), starts[topic][k] if starts else 0, v) for k, v in ends[topic].items()]
        if not bounds or any(lo > hi for _, lo, hi in bounds):
            raise ValueError(f"Invalid offset bounds for {topic}")
        expected[topic] = sum(hi - lo for _, lo, hi in bounds)
        limits = spark.createDataFrame(bounds, ["_kafka_partition", "lo", "hi"])
        rows = spark.read.format("delta").load(f"{get_delta_config()['path']}/{topic}")
        rows = rows.join(F.broadcast(limits), "_kafka_partition").filter(
            (F.col("_kafka_topic") == topic) & (F.col("_kafka_offset") >= F.col("lo")) &
            (F.col("_kafka_offset") < F.col("hi")))
        totals[topic], distinct[topic] = rows.agg(
            F.count("*"), F.countDistinct("_kafka_partition", "_kafka_offset")).first()
    return expected, totals, distinct


def generate_reconciliation_report(kafka_offsets: Dict[str, int], bronze_counts: Dict[str, int], bronze_distinct_offsets: Dict[str, int]) -> Dict:
    """Generate reconciliation report comparing Kafka end offsets with Bronze."""
    report = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "topics": {},
        "summary": {
            "total_kafka_offsets": sum(kafka_offsets.values()),
            "total_bronze_records": sum(bronze_counts.values()),
            "total_bronze_distinct_offsets": sum(bronze_distinct_offsets.values()),
            "topics_matched": 0,
            "topics_mismatched": 0,
            "topics_missing": 0,
        }
    }

    all_topics = set(kafka_offsets.keys()) | set(bronze_counts.keys()) | set(bronze_distinct_offsets.keys())

    for topic in sorted(all_topics):
        kafka_count = kafka_offsets.get(topic, 0)
        bronze_count = bronze_counts.get(topic, 0)
        bronze_distinct = bronze_distinct_offsets.get(topic, 0)

        # Primary check: Kafka end offsets should equal Bronze distinct offsets
        # (Bronze keeps all events raw, deduplicated by Kafka offset)
        match = kafka_count == bronze_distinct == bronze_count
        diff = bronze_distinct - kafka_count
        diff_pct = (diff / kafka_count * 100) if kafka_count > 0 else 0

        topic_report = {
            "kafka_end_offsets": kafka_count,
            "bronze_total_records": bronze_count,
            "bronze_distinct_offsets": bronze_distinct,
            "difference": diff,
            "difference_pct": round(diff_pct, 2),
            "match": match,
            "status": "MATCH" if match else "MISMATCH"
        }

        report["topics"][topic] = topic_report

        if match:
            report["summary"]["topics_matched"] += 1
        elif bronze_distinct == 0:
            report["summary"]["topics_missing"] += 1
        else:
            report["summary"]["topics_mismatched"] += 1

        status_icon = "✅" if match else ("❌" if bronze_distinct > 0 else "⚠️")
        logger.info(f"{status_icon} {topic}: KafkaEnd={kafka_count}, BronzeDistinctOffsets={bronze_distinct}, Diff={diff} ({diff_pct:.2f}%)")

    logger.info("\n=== Summary ===")
    logger.info(f"Total Kafka End Offsets: {report['summary']['total_kafka_offsets']}")
    logger.info(f"Total Bronze Records: {report['summary']['total_bronze_records']}")
    logger.info(f"Total Bronze Distinct Offsets: {report['summary']['total_bronze_distinct_offsets']}")
    logger.info(f"Topics Matched: {report['summary']['topics_matched']}")
    logger.info(f"Topics Mismatched: {report['summary']['topics_mismatched']}")
    logger.info(f"Topics Missing: {report['summary']['topics_missing']}")

    return report


def save_report(report: Dict, output_path: str = "/opt/data/reconciliation/bronze_reconciliation.json"):
    """Save reconciliation report to file."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(report, f, indent=2, default=str)
    logger.info(f"\nReconciliation report saved to {output_path}")


def main():
    """Main entry point."""
    logger.info("Starting Bronze layer reconciliation (Kafka end offsets vs Bronze)...")

    spark = create_spark_session()

    try:
        kafka_offsets, bronze_counts, bronze_distinct_offsets = read_offset_counts(spark)

        # Generate report
        logger.info("\n--- Generating Reconciliation Report ---")
        report = generate_reconciliation_report(kafka_offsets, bronze_counts, bronze_distinct_offsets)

        # Save report
        save_report(report)

        # Overall status - exit non-zero on any mismatch
        if report["summary"]["topics_mismatched"] == 0 and report["summary"]["topics_missing"] == 0:
            logger.info("\n✅ RECONCILIATION PASSED: All Kafka end offsets match Bronze distinct offsets")
            sys.exit(0)
        else:
            logger.info("\n❌ RECONCILIATION FAILED: Some topics have offset mismatches or are missing")
            sys.exit(1)

    except Exception as e:
        logger.error(f"Reconciliation failed with error: {e}", exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    from datetime import datetime
    import json
    main()