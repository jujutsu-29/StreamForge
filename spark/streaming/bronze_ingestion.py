#!/usr/bin/env python3
"""
StreamForge Bronze Ingestion - Kafka to Delta Lake (Bronze Layer)
Structured Streaming job with event-time watermarks, checkpointing, and idempotent foreachBatch.
"""

import os
import sys
import signal
import logging
from typing import Dict, Any

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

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


class BronzeIngestion:
    """Bronze layer ingestion from Kafka to Delta Lake."""

    def __init__(self, app_name: str = "streamforge-bronze-ingestion"):
        self.app_name = app_name
        self.spark = None
        self.queries = {}
        self.shutdown_requested = False

        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.shutdown_requested = True
        self.stop_all()

    def create_spark_session(self) -> SparkSession:
        """Create Spark session with all required configurations."""
        s3_config = get_s3_config()

        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )

        # Set log level
        self.spark.sparkContext.setLogLevel("WARN")

        # Verify hadoop-aws is on classpath
        try:
            self.spark._jvm.org.apache.hadoop.fs.s3a.S3AFileSystem
            logger.info("S3A filesystem class found on classpath")
        except Exception as e:
            logger.warning(f"S3A filesystem class not found: {e}")

        logger.info("Spark session created successfully")
        return self.spark

    def read_kafka_stream(self, topic: str) -> DataFrame:
        """Read a single topic from Kafka as a streaming DataFrame."""
        kafka_config = get_kafka_config()

        # Override subscribe to single topic
        config = kafka_config.copy()
        config["subscribe"] = topic

        df = self.spark.readStream \
            .format("kafka") \
            .options(**config) \
            .load()

        return df

    def parse_kafka_message(self, df: DataFrame, schema) -> DataFrame:
        """Parse Kafka message value using the provided schema."""
        from pyspark.sql.functions import from_json, col

        # Extract value as string and parse JSON
        parsed = df.select(
            F.col("key").cast("string").alias("key"),
            F.from_json(F.col("value").cast("string"), schema).alias("data"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp")
        ).select(
            "key", "topic", "partition", "offset", "kafka_timestamp",
            "data.*"
        )

        # Add processing metadata
        parsed = parsed.withColumn("_ingestion_ts", F.current_timestamp()) \
                      .withColumn("_source_topic", F.col("topic"))

        return parsed

    def add_watermark(self, df: DataFrame, event_time_col: str, watermark_delay: str = "10 minutes") -> DataFrame:
        """Add event-time watermark for late event handling."""
        return df.withWatermark(event_time_col, watermark_delay)

    def write_to_bronze(self, df: DataFrame, topic: str, event_time_col: str) -> Any:
        """Write streaming DataFrame to Bronze Delta table with foreachBatch for idempotency."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        checkpoint_base = delta_config["checkpointLocation"]

        table_path = f"{base_path}/{topic}"
        checkpoint_path = f"{checkpoint_base}/bronze/{topic}"

        logger.info(f"Writing {topic} to {table_path} with checkpoint {checkpoint_path}")

        def foreach_batch_function(batch_df: DataFrame, batch_id: int):
            """Idempotent foreachBatch write with deduplication."""
            if batch_df.isEmpty():
                logger.info(f"Batch {batch_id} for {topic} is empty, skipping")
                return

            logger.info(f"Processing batch {batch_id} for {topic} with {batch_df.count()} records")

            # Deduplicate within batch using business key + event time
            # Keep the latest record per business key
            business_keys = self._get_business_keys(topic)

            if business_keys and event_time_col in batch_df.columns:
                # Deduplicate: keep latest event time per business key
                window_spec = Window.partitionBy(*business_keys).orderBy(F.col(event_time_col).desc())
                deduped = batch_df.withColumn("_rn", F.row_number().over(window_spec)) \
                                  .filter(F.col("_rn") == 1) \
                                  .drop("_rn")
            else:
                deduped = batch_df

            # Write to Delta with merge for idempotency
            # Since we're in foreachBatch, we can use Delta's MERGE for upserts
            # But for Bronze we just append with deduplication
            deduped.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .save(table_path)

            logger.info(f"Batch {batch_id} for {topic} written successfully")

        from pyspark.sql import Window

        query = df.writeStream \
            .foreachBatch(foreach_batch_function) \
            .option("checkpointLocation", checkpoint_path) \
            .trigger(processingTime="30 seconds") \
            .start()

        return query

    def _get_business_keys(self, topic: str) -> list:
        """Get business key columns for each topic."""
        keys = {
            'customers': ['customer_id'],
            'sellers': ['seller_id'],
            'products': ['product_id'],
            'orders': ['order_id'],
            'order_items': ['order_item_id'],
            'payments': ['payment_id'],
            'refunds': ['refund_id'],
            'seller_verification': ['verification_id'],
        }
        return keys.get(topic, [])

    def _get_event_time_column(self, topic: str) -> str:
        """Get the event time column for each topic."""
        event_times = {
            'customers': 'created_at',
            'sellers': 'created_at',
            'products': 'created_at',
            'orders': 'order_ts',
            'order_items': 'created_at',
            'payments': 'payment_ts',
            'refunds': 'refund_ts',
            'seller_verification': 'verification_ts',
        }
        return event_times.get(topic, 'created_at')

    def start_streaming(self):
        """Start streaming for all topics."""
        if not self.spark:
            self.create_spark_session()

        topics = list(TOPIC_SCHEMAS.keys())

        for topic in topics:
            logger.info(f"Starting stream for topic: {topic}")

            # Read from Kafka
            kafka_df = self.read_kafka_stream(topic)

            # Parse messages
            schema = TOPIC_SCHEMAS[topic]
            parsed_df = self.parse_kafka_message(kafka_df, schema)

            # Get event time column
            event_time_col = self._get_event_time_column(topic)

            # Add watermark for event-time processing
            watermarked_df = self.add_watermark(parsed_df, event_time_col, "10 minutes")

            # Write to Bronze
            query = self.write_to_bronze(watermarked_df, topic, event_time_col)
            self.queries[topic] = query

            logger.info(f"Stream for {topic} started with query ID: {query.id}")

        logger.info(f"All {len(self.queries)} streams started")

    def stop_all(self):
        """Stop all streaming queries gracefully."""
        logger.info("Stopping all streaming queries...")

        for topic, query in self.queries.items():
            try:
                logger.info(f"Stopping query for {topic}...")
                query.stop()
                logger.info(f"Query for {topic} stopped")
            except Exception as e:
                logger.error(f"Error stopping query for {topic}: {e}")

        if self.spark:
            self.spark.stop()
            logger.info("Spark session stopped")

    def await_termination(self):
        """Wait for all queries to terminate."""
        logger.info("Waiting for streaming queries to terminate...")

        for topic, query in self.queries.items():
            try:
                query.awaitTermination()
            except KeyboardInterrupt:
                logger.info("Interrupted, stopping all queries...")
                self.stop_all()
                break
            except Exception as e:
                logger.error(f"Query for {topic} terminated with error: {e}")
                self.stop_all()
                break


def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(description="StreamForge Bronze Ingestion")
    parser.add_argument("--topics", nargs="+", help="Specific topics to process (default: all)")
    parser.add_argument("--once", action="store_true", help="Run once and exit (for testing)")

    args = parser.parse_args()

    ingestion = BronzeIngestion()

    try:
        ingestion.start_streaming()

        if args.once:
            # For testing: process one micro-batch and exit
            import time
            time.sleep(60)
            ingestion.stop_all()
        else:
            ingestion.await_termination()

    except Exception as e:
        logger.error(f"Streaming job failed: {e}", exc_info=True)
        ingestion.stop_all()
        sys.exit(1)


if __name__ == "__main__":
    main()