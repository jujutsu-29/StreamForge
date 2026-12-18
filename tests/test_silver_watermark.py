#!/usr/bin/env python3
"""
Test for Silver watermark logic (Fix 1).
Tests:
1. Run 1 loads 100 rows. Run 2 with nothing new processes 0 rows.
2. Insert one LATE row (old updated_at, new _ingest_ts) into Bronze. Run 3 must pick it up.
"""

import os
import sys
import tempfile
import shutil
from datetime import datetime, timedelta

import pytest
from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F


# Add project paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'batch'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'common'))

from silver_build import SilverBuilder


@pytest.fixture(scope="session")
def spark():
    """Create local Spark session for tests."""
    spark = SparkSession.builder \
        .appName("silver-watermark-tests") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def temp_dir():
    """Create temporary directory for Delta tables (shared across test class)."""
    tmp = tempfile.mkdtemp(prefix="silver_test_")
    yield tmp
    shutil.rmtree(tmp, ignore_errors=True)


class TestSilverWatermark:
    """Test Silver watermark logic (Fix 1)."""

    @pytest.fixture(autouse=True)
    def setup(self, spark, temp_dir, monkeypatch):
        """Setup for each test - create fresh Bronze/Silver dirs but reuse temp_dir."""
        monkeypatch.setenv("PII_SALT", "watermark-test-only")
        self.spark = spark
        self.temp_dir = temp_dir
        self.bronze_path = os.path.join(temp_dir, "bronze", "customers")
        self.silver_path = os.path.join(temp_dir, "silver", "customers")
        self.watermark_path = os.path.join(temp_dir, "silver", "_pipeline_watermarks")

        # Patch silver_build config
        import silver_build
        self.original_get_delta_config = silver_build.get_delta_config
        silver_build.get_delta_config = lambda: {"path": os.path.join(temp_dir, "bronze")}

        yield

        silver_build.get_delta_config = self.original_get_delta_config

    def test_run1_loads_data(self, spark, temp_dir):
        """Run 1: Load 100 rows, verify watermark is set."""
        # Create test Bronze data
        data = [
            Row(customer_id=f"C{i}", email=f"user{i}@test.com", phone=f"555-{i:04d}",
                updated_at=datetime(2026, 1, 1, 10, 0, 0) + timedelta(minutes=i),
                _ingest_ts=datetime(2026, 1, 1, 10, 0, 0) + timedelta(minutes=i),
                _kafka_offset=i, _kafka_partition=0, _kafka_topic="customers")
            for i in range(100)
        ]

        df = spark.createDataFrame(data)
        df.write.format("delta").mode("overwrite").save(self.bronze_path)

        # Run Silver build
        builder = SilverBuilder(app_name="test-watermark")
        builder.spark = spark

        result = builder.run(["customers"], full_refresh=True)
        assert result[0]["bronze_count"] == 100
        assert result[0]["silver_count"] == 100

        # Check watermark was set
        from delta.tables import DeltaTable
        assert DeltaTable.isDeltaTable(spark, self.watermark_path)
        wm_df = spark.read.format("delta").load(self.watermark_path)
        wm_row = wm_df.filter(F.col("topic") == "customers").agg(F.max("last_ingest_ts")).collect()[0][0]
        assert wm_row is not None
        print(f"Run 1: Watermark set to {wm_row}")

    def test_run2_no_new_data(self, spark, temp_dir):
        """Run 2: With no new data, should process 0 rows."""
        builder = SilverBuilder(app_name="test-watermark-2")
        builder.spark = spark

        result = builder.run(["customers"], full_refresh=False)
        # Should process 0 rows because no new _ingest_ts > watermark
        assert result[0]["bronze_count"] == 0
        print("Run 2: Correctly processed 0 rows")

    def test_run3_late_event_picked_up(self, spark, temp_dir):
        """Run 3: Insert late event (old updated_at, new _ingest_ts) - must be picked up."""
        # Add a LATE event: old updated_at (2026-01-01) but NEW _ingest_ts (now)
        late_event = Row(
            customer_id="C999",
            email="late@test.com",
            phone="555-9999",
            updated_at=datetime(2026, 1, 1, 10, 0, 0),  # OLD event time
            _ingest_ts=datetime.utcnow(),  # NEW ingestion time (after watermark)
            _kafka_offset=1000,
            _kafka_partition=0,
            _kafka_topic="customers"
        )

        df = spark.createDataFrame([late_event])
        df.write.format("delta").mode("append").save(self.bronze_path)

        builder = SilverBuilder(app_name="test-watermark-3")
        builder.spark = spark

        result = builder.run(["customers"], full_refresh=False)
        # Should pick up the late event despite old updated_at
        # Bronze count for this run = 1 (the new late event)
        # Silver count = 101 (100 from run1 + 1 new)
        assert result[0]["bronze_count"] == 1
        assert result[0]["silver_count"] == 101
        print("Run 3: Late event correctly picked up via _ingest_ts watermark")


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])

def test_silver_masks_contacts_before_write(spark, monkeypatch):
    import hashlib

    monkeypatch.setenv("PII_SALT", "test-only")
    raw = spark.createDataFrame([("bad-email", None)], "email string, phone string")
    row = SilverBuilder().add_silver_metadata(raw, "customers").first()
    assert row.email == hashlib.sha256(b"test-only:bad-email").hexdigest()
    assert row.phone is None
    assert row._malformed_email


def test_reconciliation_rejects_loss_even_with_perfect_deduplication(spark, monkeypatch):
    from silver_recon import SilverReconciliation

    monkeypatch.delenv("KAFKA_STARTING_OFFSETS", raising=False)
    batch = spark.createDataFrame([("order1",)], "order_id string")
    report = SilverReconciliation().verify_full_pipeline(
        "orders", 2, batch, batch, batch, batch.limit(0)
    )
    assert report["silver_ok"]
    assert report["status"] == "FAIL"
