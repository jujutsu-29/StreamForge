#!/usr/bin/env python3
"""
StreamForge Bronze Reconciliation - Source-to-sink verification.
Compares Kafka message counts with Bronze Delta table counts.
"""

import os
import sys
import json
from datetime import datetime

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
        print("S3A filesystem class found on classpath")
    except Exception as e:
        print(f"S3A filesystem class not found: {e}")

    return spark


def get_kafka_message_counts(spark: SparkSession) -> dict:
    """Get message counts from Kafka topics."""
    kafka_config = get_kafka_config()

    counts = {}
    for topic in TOPIC_SCHEMAS.keys():
        try:
            df = spark.read \
                .format("kafka") \
                .options(**kafka_config) \
                .option("subscribe", topic) \
                .load()

            count = df.count()
            counts[topic] = count
            print(f"Kafka {topic}: {count} messages")
        except Exception as e:
            print(f"Error reading Kafka topic {topic}: {e}")
            counts[topic] = 0

    return counts


def get_bronze_table_counts(spark: SparkSession) -> dict:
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
            print(f"Bronze {topic}: {count} records")
        except Exception as e:
            print(f"Error reading Bronze table {topic} at {table_path}: {e}")
            counts[topic] = 0

    return counts


def generate_reconciliation_report(kafka_counts: dict, bronze_counts: dict) -> dict:
    """Generate reconciliation report comparing Kafka and Bronze counts."""
    report = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "topics": {},
        "summary": {
            "total_kafka": sum(kafka_counts.values()),
            "total_bronze": sum(bronze_counts.values()),
            "topics_matched": 0,
            "topics_mismatched": 0,
            "topics_missing": 0,
        }
    }

    all_topics = set(kafka_counts.keys()) | set(bronze_counts.keys())

    for topic in sorted(all_topics):
        kafka_count = kafka_counts.get(topic, 0)
        bronze_count = bronze_counts.get(topic, 0)

        # Calculate expected bronze count (Kafka minus duplicates from defect injection)
        # For now, we just compare raw counts
        match = kafka_count == bronze_count
        diff = bronze_count - kafka_count
        diff_pct = (diff / kafka_count * 100) if kafka_count > 0 else 0

        topic_report = {
            "kafka_count": kafka_count,
            "bronze_count": bronze_count,
            "difference": diff,
            "difference_pct": round(diff_pct, 2),
            "match": match,
            "status": "MATCH" if match else "MISMATCH"
        }

        report["topics"][topic] = topic_report

        if match:
            report["summary"]["topics_matched"] += 1
        elif bronze_count == 0:
            report["summary"]["topics_missing"] += 1
        else:
            report["summary"]["topics_mismatched"] += 1

        status_icon = "✅" if match else ("❌" if bronze_count > 0 else "⚠️")
        print(f"{status_icon} {topic}: Kafka={kafka_count}, Bronze={bronze_count}, Diff={diff} ({diff_pct:.2f}%)")

    print(f"\n=== Summary ===")
    print(f"Total Kafka messages: {report['summary']['total_kafka']}")
    print(f"Total Bronze records: {report['summary']['total_bronze']}")
    print(f"Topics matched: {report['summary']['topics_matched']}")
    print(f"Topics mismatched: {report['summary']['topics_mismatched']}")
    print(f"Topics missing: {report['summary']['topics_missing']}")

    return report


def save_report(report: dict, output_path: str = "/opt/data/reconciliation/bronze_reconciliation.json"):
    """Save reconciliation report to file."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, 'w') as f:
        json.dump(report, f, indent=2)
    print(f"\nReconciliation report saved to {output_path}")


def main():
    """Main entry point."""
    print("Starting Bronze layer reconciliation...")

    spark = create_spark_session()

    try:
        # Get counts from Kafka
        print("\n--- Reading from Kafka ---")
        kafka_counts = get_kafka_message_counts(spark)

        # Get counts from Bronze
        print("\n--- Reading from Bronze Delta tables ---")
        bronze_counts = get_bronze_table_counts(spark)

        # Generate report
        print("\n--- Generating Reconciliation Report ---")
        report = generate_reconciliation_report(kafka_counts, bronze_counts)

        # Save report
        save_report(report)

        # Overall status
        if report["summary"]["topics_mismatched"] == 0 and report["summary"]["topics_missing"] == 0:
            print("\n✅ RECONCILIATION PASSED: All topics match")
            sys.exit(0)
        else:
            print("\n❌ RECONCILIATION FAILED: Some topics have mismatches or are missing")
            sys.exit(1)

    except Exception as e:
        print(f"Reconciliation failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()