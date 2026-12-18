"""
Configuration utilities for StreamForge Spark jobs.
"""

import os
from pyspark.sql import SparkSession
from typing import Dict


def get_spark_session(app_name: str, **kwargs) -> "SparkSession":
    """Create a Spark session with Delta Lake and Kafka support."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0,"
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.470") \
        .config("spark.sql.shuffle.partitions", "6") \
        .config("spark.default.parallelism", "6") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    # Add any additional configs
    for key, value in kwargs.items():
        builder = builder.config(key, value)

    return builder.getOrCreate()


def get_kafka_config() -> Dict[str, str]:
    """Get Kafka connection configuration."""
    return {
        "kafka.bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "subscribe": os.getenv("KAFKA_TOPICS", "customers,sellers,products,orders,order_items,payments,refunds,seller_verification"),
        "startingOffsets": os.getenv("KAFKA_STARTING_OFFSETS", "earliest"),
        "failOnDataLoss": "false",
    }


def get_delta_config() -> Dict[str, str]:
    """Get Delta Lake configuration."""
    return {
        "path": os.getenv("DELTA_BASE_PATH", "s3a://bronze"),
        "checkpointLocation": os.getenv("CHECKPOINT_BASE_PATH", "s3a://checkpoints"),
    }


def get_s3_config() -> Dict[str, str]:
    """Get S3/MinIO configuration for LocalStack."""
    return {
        "fs.s3a.endpoint": os.getenv("S3_ENDPOINT", "http://localstack:4566"),
        "fs.s3a.access.key": os.getenv("AWS_ACCESS_KEY_ID", "test"),
        "fs.s3a.secret.key": os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        "fs.s3a.path.style.access": "true",
        "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.connection.ssl.enabled": "false",
    }