#!/usr/bin/env python3
"""
Test for SCD2 logic (Fix 2).
Tests the build_scd2_versions and merge_scd2 functions.
"""

import os
import sys
import tempfile
import shutil
from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType, TimestampType

# Add project paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'batch'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'common'))

from gold_build import build_scd2_versions, merge_scd2


@pytest.fixture(scope="session")
def spark():
    """Create local Spark session for tests."""
    spark = SparkSession.builder \
        .appName("scd2-tests") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


@pytest.fixture
def temp_dir():
    """Create temporary directory for Delta tables."""
    tmp = tempfile.mkdtemp(prefix="scd2_test_")
    yield tmp
    shutil.rmtree(tmp, ignore_errors=True)


class TestSCD2:
    """Test SCD2 logic (Fix 2)."""

    def test_build_scd2_versions_basic(self, spark):
        """Test 1: Build SCD2 versions from change history."""
        # Create test data: one customer changes city twice
        base_time = datetime(2026, 1, 1, 10, 0, 0)
        data = [
            Row(customer_id="C1", email="a@b.com", phone="555-0001",
                first_name="John", last_name="Doe", city="NYC",
                updated_at=base_time, _kafka_offset=1),
            Row(customer_id="C1", email="a@b.com", phone="555-0001",
                first_name="John", last_name="Doe", city="LA",
                updated_at=base_time + timedelta(days=10), _kafka_offset=2),
            Row(customer_id="C1", email="a@b.com", phone="555-0001",
                first_name="John", last_name="Doe", city="SF",
                updated_at=base_time + timedelta(days=20), _kafka_offset=3),
            Row(customer_id="C2", email="c@d.com", phone="555-0002",
                first_name="Jane", last_name="Smith", city="Chicago",
                updated_at=base_time, _kafka_offset=4),
        ]

        df = spark.createDataFrame(data)

        tracked_cols = ["email", "phone", "first_name", "last_name", "city"]
        versions = build_scd2_versions(
            df, key="customer_id", tracked_cols=tracked_cols,
            ts_col="updated_at", sk_name="customer_sk", offset_col="_kafka_offset"
        )

        results = versions.collect()
        assert len(results) == 4  # C1 has 3 versions, C2 has 1 (with valid_from=1900)

        c1_versions = [r for r in results if r.customer_id == "C1"]
        assert len(c1_versions) == 3

        # Check valid_from/valid_to ordering
        c1_versions.sort(key=lambda x: x.valid_from)
        assert c1_versions[0].city == "NYC"
        assert c1_versions[1].city == "LA"
        assert c1_versions[2].city == "SF"

        # Check valid ranges don't overlap
        assert c1_versions[0].valid_to == c1_versions[1].valid_from
        assert c1_versions[1].valid_to == c1_versions[2].valid_from
        assert c1_versions[2].valid_to is None  # current

        # Check is_current
        assert c1_versions[0].is_current is False
        assert c1_versions[1].is_current is False
        assert c1_versions[2].is_current is True

        # Check surrogate keys are stable (same input = same key)
        sks = [r.customer_sk for r in c1_versions]
        assert len(set(sks)) == 3  # All unique

        print("Test 1 passed: build_scd2_versions creates correct intervals")

    def test_build_scd2_versions_idempotent(self, spark):
        """Test 2: Running build_scd2_versions twice produces identical keys."""
        base_time = datetime(2026, 1, 1, 10, 0, 0)
        data = [
            Row(customer_id="C1", email="a@b.com", phone="555-0001",
                city="NYC", updated_at=base_time, _kafka_offset=1),
            Row(customer_id="C1", email="a@b.com", phone="555-0001",
                city="LA", updated_at=base_time + timedelta(days=10), _kafka_offset=2),
        ]

        df = spark.createDataFrame(data)
        tracked_cols = ["email", "phone", "city"]

        v1 = build_scd2_versions(df, "customer_id", tracked_cols, "updated_at", "customer_sk")
        v2 = build_scd2_versions(df, "customer_id", tracked_cols, "updated_at", "customer_sk")

        sk1 = {r.customer_id: r.customer_sk for r in v1.collect()}
        sk2 = {r.customer_id: r.customer_sk for r in v2.collect()}

        assert sk1 == sk2  # Stable surrogate keys
        print("Test 2 passed: Surrogate keys are stable across runs")

    def test_merge_scd2_full_rebuild(self, spark, temp_dir):
        """Test 3: Full rebuild MERGE - feed ALL versions from build_scd2_versions (gold_build pattern)."""
        table_path = os.path.join(temp_dir, "dim_customer")

        # Initial load: customer C1 with 2 versions
        base_time = datetime(2026, 1, 1, 10, 0, 0)
        v1_data = [
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="NYC",
                valid_from=base_time, valid_to=base_time + timedelta(days=10),
                is_current=False, customer_sk=1001),
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="LA",
                valid_from=base_time + timedelta(days=10), valid_to=None,
                is_current=True, customer_sk=1002),
        ]

        spark.createDataFrame(v1_data).write.format("delta").mode("overwrite").save(table_path)

        # In gold_build pattern, we build SCD2 from Bronze (ALL versions with correct intervals)
        # and then MERGE those versions. The merge receives ALL versions, old ones re-closed.
        base_time + timedelta(days=20)
        v2_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("city", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_to", TimestampType(), True),
            StructField("is_current", BooleanType(), True),
            StructField("customer_sk", LongType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])
        # ALL versions including the NEW one (full rebuild pattern like gold_build)
        # Note: the OLD v2 now gets valid_to set to new version's valid_from
        # All versions must include _gold_ts column
        gold_ts = datetime.now()
        all_versions = [
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="NYC",
                valid_from=base_time, valid_to=base_time + timedelta(days=10),
                is_current=False, customer_sk=1001, _gold_ts=gold_ts),
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="LA",
                valid_from=base_time + timedelta(days=10), valid_to=base_time + timedelta(days=20),
                is_current=False, customer_sk=1002, _gold_ts=gold_ts),  # OLD v2 now CLOSED
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="SF",
                valid_from=base_time + timedelta(days=20), valid_to=None,
                is_current=True, customer_sk=1003, _gold_ts=gold_ts),
        ]

        all_versions_df = spark.createDataFrame(all_versions, schema=v2_schema)

        merge_scd2(spark, all_versions_df, table_path, "customer_sk")

        # Verify: should now have 3 versions, new one is current
        result = spark.read.format("delta").load(table_path).collect()
        c1 = [r for r in result if r.customer_id == "C1"]
        c1.sort(key=lambda x: x.valid_from)

        assert len(c1) == 3
        # Original v1: unchanged
        assert c1[0].valid_to == base_time + timedelta(days=10)
        assert c1[0].is_current is False
        # Original v2: now closed (was current, now has valid_to)
        assert c1[1].valid_from == base_time + timedelta(days=10)
        assert c1[1].valid_to == base_time + timedelta(days=20)
        assert c1[1].is_current is False
        # New version: current
        assert c1[2].is_current is True
        assert c1[2].valid_from == base_time + timedelta(days=20)
        assert c1[2].valid_to is None

        print("Test 3 passed: Full rebuild MERGE of all versions works correctly")

    def test_point_in_time_join(self, spark):
        """Test 4: Fact with order_ts between versions resolves to correct SK."""
        # Build dimension with 2 versions
        base_time = datetime(2026, 1, 1, 10, 0, 0)
        dim_data = [
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="NYC",
                valid_from=base_time, valid_to=base_time + timedelta(days=10),
                is_current=False, customer_sk=1001),
            Row(customer_id="C1", email="a@b.com", phone="555-0001", city="LA",
                valid_from=base_time + timedelta(days=10), valid_to=None,
                is_current=True, customer_sk=1002),
        ]
        dim_df = spark.createDataFrame(dim_data)

        # Fact with order_ts in first version's range
        fact_data = [
            Row(order_id="O1", customer_id="C1", order_ts=base_time + timedelta(days=5)),
            Row(order_id="O2", customer_id="C1", order_ts=base_time + timedelta(days=15)),
        ]
        fact_df = spark.createDataFrame(fact_data)

        # Point-in-time join
        joined = fact_df.alias("f").join(
            dim_df.alias("d"),
            (F.col("f.customer_id") == F.col("d.customer_id")) &
            (F.col("f.order_ts") >= F.col("d.valid_from")) &
            ((F.col("d.valid_to").isNull()) | (F.col("f.order_ts") < F.col("d.valid_to"))),
            "left"
        ).select("f.order_id", "d.customer_sk")

        results = joined.collect()
        assert results[0].customer_sk == 1001  # First version (NYC)
        assert results[1].customer_sk == 1002  # Second version (LA)

        print("Test 4 passed: Point-in-time join resolves to correct version")


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])

def test_foreign_keys_classify_each_fact_once(spark):
    from gold_sc2_test import foreign_key_counts

    facts = spark.createDataFrame([(1,), (-1,), (2,), (None,)], "sk long")
    dimension = spark.createDataFrame([(1,), (1,), (-1,)], "sk long")
    assert foreign_key_counts(facts, dimension, "sk") == {
        "valid": 1, "unknown": 1, "invalid": 2, "resolved_pct": 50.0
    }


def test_bronze_generator_fields(spark):
    import json
    from common.schemas import TOPIC_SCHEMAS
    from streaming.bronze_ingestion import BronzeIngestion

    timestamp = "2025-01-01T00:00:00+00:00"
    for topic, payload, expected in [
        ("orders", {"order_ts": timestamp, "seller_id": "S1"}, {"seller_id": "S1"}),
        ("orders", {"order_timestamp": timestamp}, {}),
        ("payments", {"payment_ts": timestamp, "payment_method": "card"}, {"method": "card"}),
        ("refunds", {"refund_ts": timestamp}, {}),
        ("seller_verification", {"verification_ts": timestamp}, {}),
        ("order_items", {"line_total": 17.5}, {"total_price": 17.5}),
        ("products", {"base_price": 12.5}, {"price": 12.5}),
    ]:
        df = spark.createDataFrame(
            [("k", json.dumps(payload), topic, 0, 1, datetime(2025, 1, 1))],
            "key string, value string, topic string, partition int, offset long, timestamp timestamp",
        )
        parsed = BronzeIngestion.parse_kafka_message(None, df, TOPIC_SCHEMAS[topic]).first()
        for name, value in expected.items():
            assert parsed[name] == value
        if timestamp in payload.values():
            assert parsed[BronzeIngestion._get_event_time_column(None, topic)] is not None
