#!/usr/bin/env python3
"""
StreamForge Bronze Ingestion - Kafka to Delta Lake (Bronze Layer)
Structured Streaming job with checkpointing and idempotent foreachBatch.

Bronze layer keeps ALL events raw (append-only) with Kafka metadata:
  _kafka_topic, _kafka_partition, _kafka_offset, _ingest_ts, _batch_id

Idempotent writes via Delta MERGE on (topic, partition, offset).
No deduplication in Bronze - that happens in Silver layer.
"""

import json
import os
import sys
import signal
import logging
from typing import Any

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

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
        self.available_now = False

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
        offsets = config["startingOffsets"]
        if offsets.lstrip().startswith("{"):
            config["startingOffsets"] = json.dumps({topic: json.loads(offsets)[topic]})

        df = self.spark.readStream \
            .format("kafka") \
            .options(**config) \
            .load()

        return df

    def parse_kafka_message(self, df: DataFrame, schema) -> DataFrame:
        """Parse Kafka message value using the provided schema."""
        # Consume both the generator's wire names and canonical Delta names.
        aliases = {
            "price": "base_price",
            "total_price": "line_total",
            "method": "payment_method",
            "processor_txn_id": "processor_transaction_id",
            "order_ts": "order_timestamp",
            "payment_ts": "payment_timestamp",
            "refund_ts": "refund_timestamp",
            "verification_ts": "verification_timestamp",
        }
        wire_schema = type(schema)(list(schema.fields))
        for field in schema:
            if field.name in aliases:
                wire_schema.add(aliases[field.name], field.dataType)


        # Extract value as string and parse JSON, KEEP all Kafka metadata
        parsed = df.select(
            F.col("key").cast("string").alias("key"),
            F.from_json(F.col("value").cast("string"), wire_schema).alias("data"),
            F.col("topic").alias("_kafka_topic"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.col("timestamp").alias("_kafka_timestamp")
        ).select(
            "key", "_kafka_topic", "_kafka_partition", "_kafka_offset", "_kafka_timestamp",
            *(F.coalesce(F.col(f"data.{name}"), F.col(f"data.{aliases[name]}")).alias(name)
              if name in aliases else F.col(f"data.{name}") for name in schema.names)
        )

        # Add processing metadata
        parsed = parsed.withColumn("_ingest_ts", F.current_timestamp()) \
                      .withColumn("_source_topic", F.col("_kafka_topic"))

        return parsed

    def write_to_bronze(self, df: DataFrame, topic: str) -> Any:
        """Write streaming DataFrame to Bronze Delta table with foreachBatch for idempotency.

        Idempotent via Delta MERGE on (_kafka_topic, _kafka_partition, _kafka_offset).
        Bronze keeps ALL events raw - no deduplication here.
        """
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        checkpoint_base = delta_config["checkpointLocation"]

        table_path = f"{base_path}/{topic}"
        checkpoint_path = f"{checkpoint_base}/bronze/{topic}"

        logger.info(f"Writing {topic} to {table_path} with checkpoint {checkpoint_path}")

        def foreach_batch_function(batch_df: DataFrame, batch_id: int):
            """Idempotent foreachBatch write using Delta MERGE on Kafka offsets."""
            if batch_df.isEmpty():
                logger.info(f"Batch {batch_id} for {topic} is empty, skipping")
                return

            logger.info(f"Processing batch {batch_id} for {topic} with {batch_df.count()} records")

            # Add batch_id for traceability
            batch_df = batch_df.withColumn("_batch_id", F.lit(batch_id).cast(LongType()))

            # Write to Delta with MERGE for idempotency on Kafka offsets
            # This ensures exactly-once semantics even if batch is retried
            from delta.tables import DeltaTable

            try:
                # Check if table exists
                if DeltaTable.isDeltaTable(self.spark, table_path):
                    bronze_table = DeltaTable.forPath(self.spark, table_path)

                    # MERGE on Kafka metadata (topic, partition, offset) for idempotency
                    merge_condition = (
                        "target._kafka_topic = source._kafka_topic AND "
                        "target._kafka_partition = source._kafka_partition AND "
                        "target._kafka_offset = source._kafka_offset"
                    )

                    bronze_table.alias("target").merge(
                        batch_df.alias("source"),
                        merge_condition
                    ).whenNotMatchedInsertAll().execute()

                    logger.info(f"Batch {batch_id} for {topic} MERGEd successfully")
                else:
                    # First run - create table
                    batch_df.write \
                        .format("delta") \
                        .mode("overwrite") \
                        .option("mergeSchema", "true") \
                        .save(table_path)
                    logger.info(f"Created new Bronze table for {topic} with batch {batch_id}")

            except Exception as e:
                logger.error(f"Error writing batch {batch_id} for {topic}: {e}", exc_info=True)
                raise

        query = df.writeStream \
            .foreachBatch(foreach_batch_function) \
            .option("checkpointLocation", checkpoint_path) \
            .trigger(**({"availableNow": True} if self.available_now else {"processingTime": "30 seconds"})) \
            .start()

        return query

    def _get_event_time_column(self, topic: str) -> str:
        """Get the event time column for each topic (kept for reference, not used for watermark)."""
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

            # Parse messages (keeps all Kafka metadata)
            schema = TOPIC_SCHEMAS[topic]
            parsed_df = self.parse_kafka_message(kafka_df, schema)

            # NO withWatermark - Bronze is append-only, no stateful processing
            # Watermark is used in Silver layer for late-event handling

            # Write to Bronze
            query = self.write_to_bronze(parsed_df, topic)
            self.queries[topic] = query
            if self.available_now:
                # Bound concurrent Kafka readers and Delta writers on laptops.
                query.awaitTermination()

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
    parser.add_argument("--wait-for-data", action="store_true", help="Wait for all data to be processed (for testing)")

    args = parser.parse_args()

    ingestion = BronzeIngestion()

    try:
        ingestion.available_now = args.once or args.wait_for_data
        ingestion.start_streaming()

        if ingestion.available_now:
            ingestion.stop_all()
        else:
            ingestion.spark.streams.awaitAnyTermination()

    except Exception as e:
        logger.error(f"Streaming job failed: {e}", exc_info=True)
        ingestion.stop_all()
        sys.exit(1)


if __name__ == "__main__":
    main()