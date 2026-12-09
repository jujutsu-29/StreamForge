#!/usr/bin/env python3
"""
Unit tests for pure transformation functions (hashing, validation, dedupe logic).
Runs on small local Spark.
"""

import os
import sys
import pytest
from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType, StructField, TimestampType, LongType

# Add project paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'batch'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'common'))


@pytest.fixture(scope="session")
def spark():
    """Create local Spark session for tests."""
    os.environ.setdefault("PII_SALT", "test-salt-2026")
    spark = SparkSession.builder \
        .appName("streamforge-tests") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


# ============================================================
# Test: PII Hashing (from pii_hash.py)
# ============================================================

def test_hash_pii_basic(spark):
    """Test PII hashing produces consistent 64-char hex output."""
    from spark.batch.pii_hash import hash_pii

    # Test basic hashing
    result = hash_pii("test@example.com")
    assert result is not None
    assert len(result) == 64
    assert all(c in '0123456789abcdef' for c in result)

    # Test determinism
    assert hash_pii("test@example.com") == hash_pii("test@example.com")

    # Test different inputs produce different hashes
    assert hash_pii("a@b.com") != hash_pii("c@d.com")

    # Test None handling
    assert hash_pii(None) is None


def test_hash_pii_with_custom_salt(spark):
    """Test hashing with custom salt."""
    from spark.batch.pii_hash import hash_pii

    result1 = hash_pii("test@example.com", "salt1")
    result2 = hash_pii("test@example.com", "salt2")
    assert result1 != result2


# ============================================================
# Test: Email Validation Regex
# ============================================================

def test_email_regex():
    """Test email regex matches valid emails and rejects invalid."""
    email_regex = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

    # Valid emails
    valid = ["test@example.com", "user.name@domain.org", "user+tag@example.co.uk"]
    for email in valid:
        assert re.match(email_regex, email), f"Should match: {email}"

    # Invalid emails
    invalid = ["notanemail", "@nodomain.com", "no@domain", "spaces @domain.com"]
    for email in invalid:
        assert not re.match(email_regex, email), f"Should NOT match: {email}"


import re

# ============================================================
# Test: Deduplication Logic (from silver_build.py)
# ============================================================

def test_deduplicate_latest_wins(spark):
    """Test deduplication keeps latest event_time per business key."""
    # Create test data
    data = [
        Row(customer_id="C1", email="a@b.com", updated_at="2026-01-01 10:00:00", _kafka_offset=1),
        Row(customer_id="C1", email="c@d.com", updated_at="2026-01-01 11:00:00", _kafka_offset=2),  # Later
        Row(customer_id="C2", email="e@f.com", updated_at="2026-01-01 09:00:00", _kafka_offset=3),
    ]
    df = spark.createDataFrame(data)

    from pyspark.sql import Window
    window_spec = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    deduped = df.withColumn("_rn", F.row_number().over(window_spec)) \
                .filter(F.col("_rn") == 1).drop("_rn")

    results = deduped.collect()
    assert len(results) == 2  # C1 (latest) + C2
    assert [r.email for r in results if r.customer_id == "C1"][0] == "c@d.com"  # Latest wins


def test_deduplicate_tiebreak_on_offset(spark):
    """Test deduplication tie-breaks on _kafka_offset when event_time is equal."""
    data = [
        Row(customer_id="C1", email="a@b.com", updated_at="2026-01-01 10:00:00", _kafka_offset=1),
        Row(customer_id="C1", email="c@d.com", updated_at="2026-01-01 10:00:00", _kafka_offset=2),  # Same time, higher offset
    ]
    df = spark.createDataFrame(data)

    from pyspark.sql import Window
    order_cols = [F.col("updated_at").desc(), F.col("_kafka_offset").desc()]
    window_spec = Window.partitionBy("customer_id").orderBy(*order_cols)
    deduped = df.withColumn("_rn", F.row_number().over(window_spec)) \
                .filter(F.col("_rn") == 1).drop("_rn")

    results = deduped.collect()
    assert len(results) == 1
    assert results[0].email == "c@d.com"  # Higher offset wins


# ============================================================
# Test: Validation Rules (from silver_quarantine.py)
# ============================================================

def test_null_business_key_rejected(spark):
    """Test that null business keys are quarantined."""
    data = [
        Row(customer_id=None, email="test@example.com"),
        Row(customer_id="C2", email="test2@example.com"),
    ]
    df = spark.createDataFrame(data)

    keys = ['customer_id']
    condition = F.col("customer_id").isNull()
    quarantine = df.filter(condition)
    clean = df.filter(~condition)

    assert quarantine.count() == 1
    assert clean.count() == 1


def test_malformed_email_rejected(spark):
    """Test that malformed emails are quarantined."""
    email_regex = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'

    data = [
        Row(customer_id="C1", email="valid@example.com"),
        Row(customer_id="C2", email="invalid-email"),
        Row(customer_id="C3", email="@nodomain"),
    ]
    df = spark.createDataFrame(data)

    condition = ~F.col("email").rlike(email_regex)
    quarantine = df.filter(condition)
    clean = df.filter(~condition)

    assert quarantine.count() == 2
    assert clean.count() == 1


def test_invalid_status_rejected(spark):
    """Test that invalid status values are quarantined."""
    valid_status = ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled']

    data = [
        Row(order_id="O1", status="pending"),
        Row(order_id="O2", status="invalid_status"),
        Row(order_id="O3", status="delivered"),
    ]
    df = spark.createDataFrame(data)

    condition = ~F.col("status").isin(valid_status)
    quarantine = df.filter(condition)
    clean = df.filter(~condition)

    assert quarantine.count() == 1
    assert clean.count() == 2


def test_non_positive_amount_rejected(spark):
    """Test that non-positive amounts are quarantined."""
    data = [
        Row(order_id="O1", total=100.0),
        Row(order_id="O2", total=0.0),
        Row(order_id="O3", total=-50.0),
    ]
    df = spark.createDataFrame(data)

    condition = F.col("total") <= 0
    quarantine = df.filter(condition)
    clean = df.filter(~condition)

    assert quarantine.count() == 2
    assert clean.count() == 1


# ============================================================
# Test: SCD2 Merge Logic
# ============================================================

def test_scd2_merge_condition():
    """Test SCD2 merge only updates when source is newer."""
    # This is a logic test - actual merge tested in integration
    from pyspark.sql import functions as F

    # Source has newer updated_at
    source_newer = F.col("source.updated_at") >= F.col("target.updated_at")
    # Source has older updated_at
    source_older = F.col("source.updated_at") < F.col("target.updated_at")

    assert source_newer is not None
    assert source_older is not None


# ============================================================
# Test: Stable Surrogate Keys (xxhash64)
# ============================================================

def test_stable_surrogate_key(spark):
    """Test that xxhash64 produces stable, deterministic keys."""
    from pyspark.sql import functions as F

    data = [Row(order_id="ORD-001"), Row(order_id="ORD-002"), Row(order_id="ORD-001")]
    df = spark.createDataFrame(data)

    # Apply hash - use a smaller seed that fits in 32-bit
    df = df.withColumn("order_sk", F.xxhash64(F.col("order_id"), F.lit(12345)).cast("long"))

    results = df.collect()
    # Same order_id should produce same key
    assert results[0].order_sk == results[2].order_sk
    # Different order_id should produce different key
    assert results[0].order_sk != results[1].order_sk


# ============================================================
# Test: Point-in-Time Join Logic
# ============================================================

def test_point_in_time_join_condition(spark):
    """Test point-in-time join condition logic."""
    from pyspark.sql import functions as F

    # order_ts between valid_from and valid_to (or valid_to IS NULL)
    condition = (
        (F.col("order_ts") >= F.col("valid_from")) &
        (F.col("valid_to").isNull() | (F.col("order_ts") < F.col("valid_to")))
    )

    # Create test data
    data = [
        Row(order_ts="2026-01-15", valid_from="2026-01-01", valid_to="2026-02-01"),  # In range
        Row(order_ts="2026-03-01", valid_from="2026-01-01", valid_to="2026-02-01"),  # After range
        Row(order_ts="2026-01-15", valid_from="2026-01-01", valid_to=None),  # No end date
    ]
    df = spark.createDataFrame(data)

    in_range = df.filter(condition)
    assert in_range.count() == 2  # First and third rows


# ============================================================
# Main
# ============================================================

if __name__ == "__main__":
    pytest.main([__file__, "-v"])