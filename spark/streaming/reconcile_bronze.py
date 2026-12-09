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
from typing import Dict, List

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Add common to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from common import (
    get_spark_session,
    get_kafka_config,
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


def get_kafka_end_offsets(spark: SparkSession) -> Dict[str, int]:
    """Get end offsets (high watermarks) from Kafka topics."""
    kafka_config = get_kafka_config()

    # We'll use the Kafka consumer API to get end offsets
    from pyspark.sql import Row
    from kafka import KafkaConsumer
    import json

    bootstrap_servers = kafka_config.get("kafka.bootstrap.servers", "kafka:9092")
    topics = list(TOPIC_SCHEMAS.keys())

    end_offsets = {}

    for topic in topics:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=bootstrap_servers,
                group_id=f"reconcile-{topic}-{datetime.now().timestamp()}",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=5000
            )

            # Assign all partitions
            partitions = consumer.partitions_for_topic(topic)
            if partitions is None:
                logger.warning(f"Topic {topic} not found in Kafka")
                end_offsets[topic] = 0
                consumer.close()
                continue

            from kafka import TopicPartition
            topic_partitions = [TopicPartition(topic, p) for p in partitions]
            consumer.assign(topic_partitions)

            # Seek to end and get offsets
            consumer.seek_to_end(*topic_partitions)
            total = 0
            for tp in topic_partitions:
                offset = consumer.position(tp)
                total += offset
                logger.debug(f"Kafka {topic} partition {tp.partition}: end offset = {offset}")

            end_offsets[topic] = total
            logger.info(f"Kafka {topic}: total end offset = {total}")
            consumer.close()

        except Exception as e:
            logger.error(f"Error reading Kafka end offsets for {topic}: {e}")
            end_offsets[topic] = 0

    return end_offsets


def get_bronze_table_counts(spark: SparkSession) -> Dict[str, int]:
    """Get record counts from Bronze Delta tables."""
    delta_config = get_delta_config()
    base_path = delta_config["path"]

    counts = {}
    for topic in TOPIC_SCHEMAS.keys():
        table_path = f"{base_path}/{topic}"
        try:
            df = spark.read.format("delta").load(table_path)
            count = df.count()
            counts[topic] = count
            logger.info(f"Bronze {topic}: {count} records")
        except Exception as e:
            logger.warning(f"Error reading Bronze table {topic} at {table_path}: {e}")
            counts[topic] = 0

    return counts


def get_bronze_distinct_offsets(spark: SparkSession) -> Dict[str, int]:
    """Get distinct Kafka offset counts from Bronze (deduplicated)."""
    delta_config = get_delta_config()
    base_path = delta_config["path"]

    counts = {}
    for topic in TOPIC_SCHEMAS.keys():
        table_path = f"{base_path}/{topic}"
        try:
            df = spark.read.format("delta").load(table_path)
            if "_kafka_offset" in df.columns and "_kafka_partition" in df.columns and "_kafka_topic" in df.columns:
                # Count distinct (topic, partition, offset) tuples
                distinct_count = df.select("_kafka_topic", "_kafka_partition", "_kafka_offset").distinct().count()
                counts[topic] = distinct_count
                logger.info(f"Bronze {topic}: {distinct_count} distinct (topic, partition, offset)")
            else:
                # Fallback to total count if metadata columns missing
                count = df.count()
                counts[topic] = count
                logger.info(f"Bronze {topic}: {count} records (no Kafka metadata columns)")
        except Exception as e:
            logger.warning(f"Error reading Bronze table {topic} at {table_path}: {e}")
            counts[topic] = 0

    return counts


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
        match = kafka_count == bronze_distinct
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

    logger.info(f"\n=== Summary ===")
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
        # Get end offsets from Kafka
        logger.info("\n--- Reading Kafka end offsets ---")
        kafka_offsets = get_kafka_end_offsets(spark)

        # Get counts from Bronze
        logger.info("\n--- Reading Bronze Delta tables ---")
        bronze_counts = get_bronze_table_counts(spark)

        # Get distinct offset counts from Bronze
        logger.info("\n--- Reading Bronze distinct (topic, partition, offset) ---")
        bronze_distinct_offsets = get_bronze_distinct_offsets(spark)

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