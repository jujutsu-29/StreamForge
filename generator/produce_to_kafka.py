#!/usr/bin/env python3
"""
Produce generated events to Kafka topics.
Reads from generated CSV files and publishes to appropriate Kafka topics.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create Kafka producer with appropriate configuration."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=5,
        compression_type='gzip',
        batch_size=16384,
        linger_ms=10,
    )


def get_partition_key(record: dict, entity: str) -> str:
    """Extract partition key based on entity type."""
    key_mapping = {
        'customers': 'customer_id',
        'sellers': 'seller_id',
        'products': 'product_id',
        'orders': 'order_id',
        'order_items': 'order_id',
        'payments': 'order_id',
        'refunds': 'order_id',
        'seller_verifications': 'seller_id',
    }
    key_field = key_mapping.get(entity, 'id')
    return str(record.get(key_field, ''))


def produce_entity(producer: KafkaProducer, topic: str, df: pd.DataFrame, rate: int, entity: str):
    """Produce records for a single entity to Kafka."""
    print(f"Producing {len(df)} records to topic '{topic}' at ~{rate} records/sec...")

    sent = 0
    errors = 0
    start_time = time.monotonic()
    pending = []

    def acknowledge():
        nonlocal sent, errors
        for future in pending:
            try:
                future.get(timeout=30)
                sent += 1
            except KafkaError as exc:
                errors += 1
                print(f"Error sending to {topic}: {exc}")
        pending.clear()

    for _, row in df.iterrows():
        record = row.to_dict()

        # Convert timestamps to ISO format strings
        for key, value in record.items():
            if pd.isna(value):
                record[key] = None
            elif hasattr(value, 'isoformat'):
                record[key] = value.isoformat()

        key = get_partition_key(record, entity)

        try:
            future = producer.send(topic, key=key, value=record)
            pending.append(future)
            if len(pending) >= 500:
                acknowledge()
        except KafkaError as e:
            errors += 1
            print(f"Error sending to {topic}: {e}")

        # Rate limiting
        if rate > 0:
            elapsed = time.monotonic() - start_time
            expected = (sent + len(pending)) / rate
            if elapsed < expected:
                time.sleep(expected - elapsed)

    acknowledge()
    producer.flush()
    elapsed = time.monotonic() - start_time
    print(f"Completed {topic}: {sent} sent, {errors} errors in {elapsed:.1f}s ({sent/elapsed:.0f} rec/s)")

    return sent, errors


def main():
    parser = argparse.ArgumentParser(description="Produce generated data to Kafka")
    parser.add_argument("--bootstrap-servers", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--data-dir", default="/app/data/generated", help="Directory with generated CSV files")
    parser.add_argument("--rate", type=int, default=10000, help="Target records per second per topic")
    parser.add_argument("--entities", nargs="+", help="Specific entities to produce (default: all)")

    args = parser.parse_args()

    data_dir = Path(args.data_dir)

    # Entity to topic mapping
    entities = {
        'customers': 'customers',
        'sellers': 'sellers',
        'products': 'products',
        'orders': 'orders',
        'order_items': 'order_items',
        'payments': 'payments',
        'refunds': 'refunds',
        'seller_verifications': 'seller_verification',
    }

    if args.entities:
        entities = {k: v for k, v in entities.items() if k in args.entities}

    print(f"Connecting to Kafka at {args.bootstrap_servers}...")
    producer = create_producer(args.bootstrap_servers)

    total_sent = 0
    total_errors = 0

    try:
        for entity, topic in entities.items():
            csv_file = data_dir / f"{entity}.csv"
            if not csv_file.exists():
                print(f"Warning: {csv_file} not found, skipping {entity}")
                continue

            print(f"\nLoading {csv_file}...")
            df = pd.read_csv(csv_file)

            # Filter out duplicate marker rows if present
            if '_is_duplicate' in df.columns:
                df = df[~df['_is_duplicate'].eq(True)]

            sent, errors = produce_entity(producer, topic, df, args.rate, entity)
            total_sent += sent
            total_errors += errors

    finally:
        producer.close()

    print("\n=== Summary ===")
    print(f"Total records sent: {total_sent}")
    print(f"Total errors: {total_errors}")

    if total_errors > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()