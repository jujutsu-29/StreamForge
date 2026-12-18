#!/usr/bin/env python3
"""
StreamForge Gold Layer Build - Star Schema with True SCD2 Dimensions
Builds: dim_customer (SCD2), dim_seller (SCD2), dim_product (SCD1), dim_date,
        fact_orders, fact_payments, fact_refunds, fact_seller_verification

SCD2 built from Bronze version history with window functions + idempotent MERGE.
Surrogate keys: xxhash64(business_key + version_timestamp) for SCD2, xxhash64(business_key) for SCD1/facts.
Unknown member: sk = -1 for all dimensions.
"""

import os
import sys
import logging
from typing import Dict, List
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, LongType, IntegerType, BooleanType, DoubleType, StructType, StructField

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


# ============================================================
# SCD2 Helper Functions (unit-testable, no Delta dependency)
# ============================================================

def build_scd2_versions(df: DataFrame, key: str, tracked_cols: List[str], ts_col: str, sk_name: str, offset_col: str = "_kafka_offset") -> DataFrame:
    """
    Build SCD2 version intervals from Bronze/Silver change history.

    Steps:
    1) One row per (key, ts): highest offset wins
    2) Drop versions where no tracked attribute changed
    3) Build intervals with valid_from/valid_to, is_current, stable surrogate key

    Returns DataFrame with: key, tracked_cols..., valid_from, valid_to, is_current, sk_name
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # 1) One row per (key, ts): highest offset wins
    w_dup = Window.partitionBy(key, ts_col).orderBy(F.col(offset_col).desc())
    v = (df.withColumn("_rn", F.row_number().over(w_dup))
            .filter(F.col("_rn") == 1)
            .drop("_rn"))

    # 2) Drop versions where no tracked attribute changed
    w = Window.partitionBy(key).orderBy(F.col(ts_col), F.col(offset_col))
    v = v.withColumn("_h", F.xxhash64(*[F.col(c) for c in tracked_cols]))
    v = v.withColumn("_prev_h", F.lag("_h").over(w))
    v = v.filter(F.col("_prev_h").isNull() | (F.col("_h") != F.col("_prev_h")))

    # 3) Intervals
    v = (v.withColumn("_next_ts", F.lead(ts_col).over(w))
            .withColumn("_is_first", F.row_number().over(w) == 1)
            .withColumn("_version_ts", F.col(ts_col))
            # first version valid "since forever" so early facts still resolve
            .withColumn("valid_from", F.when(F.col("_is_first"),
                         F.lit("1900-01-01 00:00:00").cast("timestamp")).otherwise(F.col(ts_col)))
            .withColumn("valid_to", F.col("_next_ts"))
            .withColumn("is_current", F.col("_next_ts").isNull())
            # stable surrogate key: hash of business key + version timestamp
            .withColumn(sk_name, F.xxhash64(F.col(key), F.col("_version_ts").cast("string"))))

    # Select output columns
    output_cols = [key] + tracked_cols + ["valid_from", "valid_to", "is_current", sk_name]
    return v.select(*output_cols)


def merge_scd2(spark: SparkSession, versions: DataFrame, path: str, sk: str, full_history=False) -> None:
    """
    Idempotent MERGE for SCD2 dimension.

    Matches on surrogate key (sk). When a new version arrives:
    - If the sk exists AND valid_to/is_current changed -> update (re-close old row)
    - If the sk does not exist -> insert new version

    This is idempotent: re-running with same versions produces same result.
    Late-arriving versions are handled because the MERGE condition only updates
    when valid_to or is_current actually change.

    Args:
        spark: SparkSession
        versions: DataFrame with versions to merge (must include sk column)
        path: Delta table path
        sk: surrogate key column name
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, path):
        # Add _gold_ts if not present
        if "_gold_ts" not in versions.columns:
            versions = versions.withColumn("_gold_ts", F.current_timestamp())
        versions.write.format("delta").mode("overwrite").save(path)
        return

    target = DeltaTable.forPath(spark, path)

    # Ensure target has _gold_ts column
    target_df = target.toDF()
    if "_gold_ts" not in target_df.columns:
        # Target exists but doesn't have _gold_ts, need to add it first
        from delta.tables import DeltaTable
        # Read and rewrite with _gold_ts
        target_df = target_df.withColumn("_gold_ts", F.current_timestamp())
        target_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(path)
        target = DeltaTable.forPath(spark, path)

    # Build update set: valid_to, is_current, and _gold_ts can change
    update_set = {
        "valid_to": "s.valid_to",
        "is_current": "s.is_current",
        "_gold_ts": "s._gold_ts",
    }

    # MERGE on surrogate key
    merge = (target.alias("t")
        .merge(versions.alias("s"), f"t.{sk} = s.{sk}")
        .whenMatchedUpdate(
            condition="NOT (t.valid_to <=> s.valid_to) OR t.is_current != s.is_current OR NOT (t._gold_ts <=> s._gold_ts)",
            set=update_set
        )
        .whenNotMatchedInsert(values={c: f"s.{c}" for c in versions.columns})
    )
    if full_history:
        merge = merge.whenNotMatchedBySourceDelete(condition=f"t.{sk} != -1")
    merge.execute()


class GoldBuilder:
    """Gold layer builder with SCD2 dimensions and fact tables."""

    def __init__(self, app_name: str = "streamforge-gold-build"):
        self.app_name = app_name
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        s3_config = get_s3_config()
        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return self.spark

    def read_bronze(self, topic: str) -> DataFrame:
        """Read Bronze Delta table (for SCD2 version history)."""
        delta_config = get_delta_config()
        base_path = delta_config["path"]
        table_path = f"{base_path}/{topic}"
        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Bronze {topic}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Bronze {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def read_silver(self, topic: str) -> DataFrame:
        """Read Silver Delta table (for fact joins)."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "silver")
        table_path = f"{base_path}/{topic}"
        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Silver {topic}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Silver {topic}: {e}")
            return self.spark.createDataFrame([], TOPIC_SCHEMAS.get(topic))

    def read_gold(self, table_name: str) -> DataFrame:
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"
        try:
            df = self.spark.read.format("delta").load(table_path)
            logger.info(f"Gold {table_name}: {df.count()} records")
            return df
        except Exception as e:
            logger.warning(f"Could not read Gold {table_name}: {e}")
            return self.spark.createDataFrame([], [])

    # ============================================================
    # SCD2 Dimension Builders
    # ============================================================

    def build_dim_date(self) -> DataFrame:
        logger.info("Building dim_date (SCD1)...")
        from datetime import timedelta
        # Generated orders include historical and late events before 2026.
        ref_date = datetime(2020, 1, 1).date()
        end_date = datetime(2030, 12, 31).date()
        dates = []
        current = ref_date
        while current <= end_date:
            dates.append({
                "date_key": int(current.strftime("%Y%m%d")),
                "date": current,
                "day": current.day, "month": current.month,
                "quarter": (current.month - 1) // 3 + 1,
                "year": current.year,
                "day_of_week": current.weekday(),
                "day_name": current.strftime("%A"),
                "month_name": current.strftime("%B"),
                "is_weekend": current.weekday() >= 5,
                "week_of_year": current.isocalendar()[1],
            })
            current += timedelta(days=1)
        df = self.spark.createDataFrame(dates)
        logger.info(f"dim_date: {df.count()} records")
        return df

    def build_dim_customer(self) -> DataFrame:
        """Build dim_customer SCD2 from Bronze version history."""
        logger.info("Building dim_customer (SCD2 from Bronze)...")

        from batch.silver_quarantine import validated_rows
        bronze_df, _ = validated_rows(self.read_bronze("customers"), "customers")
        if bronze_df.count() == 0:
            logger.warning("No Bronze customer data")
            return self.spark.createDataFrame([], self._get_customer_schema())

        # Apply PII hashing BEFORE building SCD2 (email, phone)
        # PII hashing already done in Silver, but Bronze has raw - need to hash here
        # Actually PII hashing is done in Silver; Bronze keeps raw for audit
        # We read from Bronze for SCD2 history, then hash before writing Gold
        # But wait - Silver already has hashed PII. Bronze has raw.
        # For SCD2 we need history from Bronze, but Gold should have hashed PII.
        # So: build SCD2 from Bronze, then hash PII columns before writing Gold.

        # Tracked columns for SCD2 change detection
        tracked_cols = ["email", "phone", "first_name", "last_name",
                        "address", "city", "state", "zip_code", "country"]
        ts_col = "updated_at"
        key = "customer_id"
        sk_name = "customer_sk"

        # Build SCD2 versions from Bronze
        versions = build_scd2_versions(
            bronze_df, key, tracked_cols, ts_col, sk_name, "_kafka_offset"
        )

        # Apply PII hashing to tracked cols before writing Gold
        # Hash email, phone - salt from env var
        pii_salt = os.getenv("PII_SALT")
        if not pii_salt:
            raise ValueError("PII_SALT environment variable must be set")

        def hash_pii(val, salt=pii_salt):
            if val is None:
                return None
            import hashlib
            return hashlib.sha256(f"{salt}:{val}".encode()).hexdigest()

        hash_udf = F.udf(hash_pii, StringType())
        for col in ["email", "phone"]:
            if col in versions.columns:
                versions = versions.withColumn(col, hash_udf(F.col(col)))

        # Add _gold_ts column if not present (required for merge_scd2)
        if "_gold_ts" not in versions.columns:
            versions = versions.withColumn("_gold_ts", F.current_timestamp())

        # Write via idempotent MERGE
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_customer"

        merge_scd2(self.spark, versions, table_path, "customer_sk", full_history=True)

        # Add unknown member
        schema = {f.name: f.dataType for f in self._get_customer_schema().fields}
        add_unknown_member(self.spark, table_path, schema, "customer_sk", "customer_id")

        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_customer: {result_df.count()} records")
        return result_df

    def build_dim_seller(self) -> DataFrame:
        logger.info("Building dim_seller (SCD2 from Bronze)...")
        from batch.silver_quarantine import validated_rows
        bronze_df, _ = validated_rows(self.read_bronze("sellers"), "sellers")
        if bronze_df.count() == 0:
            logger.warning("No Bronze seller data")
            return self.spark.createDataFrame([], self._get_seller_schema())

        tracked_cols = ["email", "phone", "business_name", "tax_id",
                        "address", "city", "state", "zip_code", "country", "bank_account"]
        ts_col = "updated_at"
        key = "seller_id"
        sk_name = "seller_sk"

        versions = build_scd2_versions(
            bronze_df, key, tracked_cols, ts_col, sk_name, "_kafka_offset"
        )

        # Hash PII - salt from env var
        pii_salt = os.getenv("PII_SALT")
        if not pii_salt:
            raise ValueError("PII_SALT environment variable must be set")

        hash_udf = F.udf(lambda v, s=pii_salt:
                         None if v is None else __import__('hashlib').sha256(f"{s}:{v}".encode()).hexdigest(), StringType())
        for col in ["email", "phone", "bank_account"]:
            if col in versions.columns:
                versions = versions.withColumn(col, hash_udf(F.col(col)))

        # Add _gold_ts column if not present (required for merge_scd2)
        if "_gold_ts" not in versions.columns:
            versions = versions.withColumn("_gold_ts", F.current_timestamp())

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_seller"

        merge_scd2(self.spark, versions, table_path, "seller_sk", full_history=True)

        schema = {f.name: f.dataType for f in self._get_seller_schema().fields}
        add_unknown_member(self.spark, table_path, schema, "seller_sk", "seller_id")

        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_seller: {result_df.count()} records")
        return result_df

    def build_dim_product(self) -> DataFrame:
        """SCD1 - stable surrogate key from product_id."""
        logger.info("Building dim_product (SCD1)...")
        silver_df = self.read_silver("products")
        if silver_df.count() == 0:
            logger.warning("No Silver product data")
            return self.spark.createDataFrame([], self._get_product_schema())

        # Stable SK: hash of product_id - use smaller seed that fits in 64-bit signed int
        source_df = silver_df.withColumn("product_sk",
            F.xxhash64(F.col("product_id"), F.lit(12345)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        source_df = source_df.select(
            "product_sk", "product_id", "seller_id", "name", "description",
            "category", "subcategory", "brand", "price", "cost", "currency",
            "weight_kg", "dimensions_cm", "_gold_ts"
        )

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_product"

        from delta.tables import DeltaTable
        if DeltaTable.isDeltaTable(self.spark, table_path):
            target = DeltaTable.forPath(self.spark, table_path)
            target.alias("t").merge(
                source_df.alias("s"),
                "t.product_id = s.product_id"
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            source_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)

        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_product: {result_df.count()} records")
        return result_df

    # ============================================================
    # Fact Table Builders with Point-in-Time Joins
    # ============================================================

    def build_fact_orders(self) -> DataFrame:
        logger.info("Building fact_orders...")
        orders_df = self.read_silver("orders")
        if orders_df.count() == 0:
            return self.spark.createDataFrame([], self._get_fact_orders_schema())

        dim_customer = self.read_gold("dim_customer")
        dim_seller = self.read_gold("dim_seller")
        dim_date = self.read_gold("dim_date")
        order_items_df = self.read_silver("order_items")

        # Point-in-time join to customer SCD2
        fact_df = orders_df.alias("o").join(
            dim_customer.alias("c"),
            (F.col("o.customer_id") == F.col("c.customer_id")) &
            (F.col("o.order_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("o.order_ts") < F.col("c.valid_to"))),
            "left"
        ).select("o.*", F.col("c.customer_sk").alias("customer_sk"))

        # The order carries the seller. Items only provide line-level amounts.
        fact_df = fact_df.alias("f").join(
            dim_seller.alias("s"),
            (F.col("f.seller_id") == F.col("s.seller_id")) &
            (F.col("f.order_ts") >= F.col("s.valid_from")) &
            (F.col("s.valid_to").isNull() | (F.col("f.order_ts") < F.col("s.valid_to"))),
            "left"
        ).select("f.*", "s.seller_sk")
        oi_agg = order_items_df.groupBy("order_id").agg(
            F.count("order_item_id").alias("line_item_count"),
            F.sum("total_price").alias("items_total")
        )
        fact_df = fact_df.join(oi_agg, "order_id", "left")

        # Unknown member fallback
        fact_df = fact_df.withColumn("customer_sk", F.coalesce(F.col("customer_sk"), F.lit(-1)))
        fact_df = fact_df.withColumn("seller_sk", F.coalesce(F.col("seller_sk"), F.lit(-1)))

        # Join date dimension
        fact_df = fact_df.withColumn("order_date", F.to_date("order_ts")) \
                         .join(dim_date, F.col("order_date") == dim_date.date, "left")
        fact_df = fact_df.withColumn("date_key", F.coalesce(F.col("date_key"), F.lit(-1)))

        # Stable surrogate key
        fact_df = fact_df.withColumn("order_sk",
            F.xxhash64(F.col("order_id"), F.lit(12345)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "order_sk", "order_id", "customer_sk", "seller_sk", "date_key",
            "order_ts", "status", "currency", "subtotal", "tax", "shipping",
            "total", "line_item_count", "items_total", "_gold_ts"
        )
        logger.info(f"fact_orders: {fact_df.count()} records")
        return fact_df

    def build_fact_payments(self) -> DataFrame:
        logger.info("Building fact_payments...")
        payments_df = self.read_silver("payments")
        if payments_df.count() == 0:
            return self.spark.createDataFrame([], self._get_fact_payments_schema())

        dim_customer = self.read_gold("dim_customer")
        dim_date = self.read_gold("dim_date")

        fact_df = payments_df.alias("p").join(
            dim_customer.alias("c"),
            (F.col("p.customer_id") == F.col("c.customer_id")) &
            (F.col("p.payment_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("p.payment_ts") < F.col("c.valid_to"))),
            "left"
        ).select("p.*", F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"))

        fact_df = fact_df.withColumn("payment_date", F.to_date("payment_ts")) \
                         .join(dim_date, F.col("payment_date") == dim_date.date, "left")
        fact_df = fact_df.withColumn("date_key", F.coalesce(F.col("date_key"), F.lit(-1)))

        fact_df = fact_df.withColumn("payment_sk",
            F.xxhash64(F.col("payment_id"), F.lit(12345)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "payment_sk", "payment_id", "order_id", "customer_sk", "date_key",
            "payment_ts", "amount", "currency", "method", "status",
            "processor", "processor_txn_id", "_gold_ts"
        )
        logger.info(f"fact_payments: {fact_df.count()} records")
        return fact_df

    def build_fact_refunds(self) -> DataFrame:
        logger.info("Building fact_refunds...")
        refunds_df = self.read_silver("refunds")
        if refunds_df.count() == 0:
            return self.spark.createDataFrame([], self._get_fact_refunds_schema())

        dim_customer = self.read_gold("dim_customer")
        dim_date = self.read_gold("dim_date")

        # Refund events identify the order but may omit its customer.
        customers = self.read_silver("orders").select(
            "order_id", F.col("customer_id").alias("order_customer_id")
        )
        refunds_df = refunds_df.join(customers, "order_id", "left").withColumn(
            "customer_id", F.coalesce("customer_id", "order_customer_id")
        )
        fact_df = refunds_df.alias("r").join(
            dim_customer.alias("c"),
            (F.col("r.customer_id") == F.col("c.customer_id")) &
            (F.col("r.refund_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("r.refund_ts") < F.col("c.valid_to"))),
            "left"
        ).select("r.*", F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"))

        fact_df = fact_df.withColumn("refund_date", F.to_date("refund_ts")) \
                         .join(dim_date, F.col("refund_date") == dim_date.date, "left")
        fact_df = fact_df.withColumn("date_key", F.coalesce(F.col("date_key"), F.lit(-1)))

        fact_df = fact_df.withColumn("refund_sk",
            F.xxhash64(F.col("refund_id"), F.lit(12345)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "refund_sk", "refund_id", "order_id", "payment_id", "customer_sk", "date_key",
            "refund_ts", "amount", "currency", "status", "reason", "_gold_ts"
        )
        logger.info(f"fact_refunds: {fact_df.count()} records")
        return fact_df

    def build_fact_seller_verification(self) -> DataFrame:
        logger.info("Building fact_seller_verification...")
        ver_df = self.read_silver("seller_verification")
        if ver_df.count() == 0:
            return self.spark.createDataFrame([], self._get_fact_seller_verification_schema())

        dim_seller = self.read_gold("dim_seller")
        dim_date = self.read_gold("dim_date")

        fact_df = ver_df.alias("v").join(
            dim_seller.alias("s"),
            (F.col("v.seller_id") == F.col("s.seller_id")) &
            (F.col("v.verification_ts") >= F.col("s.valid_from")) &
            ((F.col("s.valid_to").isNull()) | (F.col("v.verification_ts") < F.col("s.valid_to"))),
            "left"
        ).select("v.*", F.coalesce(F.col("s.seller_sk"), F.lit(-1)).alias("seller_sk"))

        fact_df = fact_df.withColumn("verification_date", F.to_date("verification_ts")) \
                         .join(dim_date, F.col("verification_date") == dim_date.date, "left")
        fact_df = fact_df.withColumn("date_key", F.coalesce(F.col("date_key"), F.lit(-1)))

        fact_df = fact_df.withColumn("verification_sk",
            F.xxhash64(F.col("verification_id"), F.lit(12345)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "verification_sk", "verification_id", "seller_id", "seller_sk", "date_key",
            "verification_ts", "status", "document_type", "document_number", "verified_by", "_gold_ts"
        )
        logger.info(f"fact_seller_verification: {fact_df.count()} records")
        return fact_df

    def write_gold(self, df: DataFrame, table_name: str, mode: str = "overwrite") -> None:
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"
        logger.info(f"Writing Gold {table_name} to {table_path} (mode={mode})")
        df.write.format("delta").mode(mode).option("mergeSchema", "true").save(table_path)

    # Schema definitions
    def _get_customer_schema(self):
        return StructType([
            StructField("customer_sk", LongType(), False),
            StructField("customer_id", StringType(), False),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("address", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("zip_code", StringType(), True),
            StructField("country", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_to", TimestampType(), True),
            StructField("is_current", BooleanType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_seller_schema(self):
        return StructType([
            StructField("seller_sk", LongType(), False),
            StructField("seller_id", StringType(), False),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("business_name", StringType(), True),
            StructField("tax_id", StringType(), True),
            StructField("address", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("zip_code", StringType(), True),
            StructField("country", StringType(), True),
            StructField("bank_account", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_to", TimestampType(), True),
            StructField("is_current", BooleanType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_product_schema(self):
        return StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("seller_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("category", StringType(), True),
            StructField("subcategory", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("cost", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("weight_kg", DoubleType(), True),
            StructField("dimensions_cm", StringType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_fact_orders_schema(self):
        return StructType([
            StructField("order_sk", LongType(), False),
            StructField("order_id", StringType(), False),
            StructField("customer_sk", LongType(), True),
            StructField("seller_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
            StructField("order_ts", TimestampType(), True),
            StructField("status", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("subtotal", DoubleType(), True),
            StructField("tax", DoubleType(), True),
            StructField("shipping", DoubleType(), True),
            StructField("total", DoubleType(), True),
            StructField("line_item_count", LongType(), True),
            StructField("items_total", DoubleType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_fact_payments_schema(self):
        return StructType([
            StructField("payment_sk", LongType(), False),
            StructField("payment_id", StringType(), False),
            StructField("order_id", StringType(), True),
            StructField("customer_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
            StructField("payment_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("method", StringType(), True),
            StructField("status", StringType(), True),
            StructField("processor", StringType(), True),
            StructField("processor_txn_id", StringType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_fact_refunds_schema(self):
        return StructType([
            StructField("refund_sk", LongType(), False),
            StructField("refund_id", StringType(), False),
            StructField("order_id", StringType(), True),
            StructField("payment_id", StringType(), True),
            StructField("customer_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
            StructField("refund_ts", TimestampType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("status", StringType(), True),
            StructField("reason", StringType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def _get_fact_seller_verification_schema(self):
        return StructType([
            StructField("verification_sk", LongType(), False),
            StructField("verification_id", StringType(), False),
            StructField("seller_id", StringType(), True),
            StructField("seller_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
            StructField("verification_ts", TimestampType(), True),
            StructField("stage", StringType(), True),
            StructField("documents", StringType(), True),
            StructField("notes", StringType(), True),
            StructField("_gold_ts", TimestampType(), True),
        ])

    def run(self) -> Dict:
        if not self.spark:
            self.create_spark_session()

        results = {}
        logger.info("=== Building Dimensions ===")
        dim_date = self.build_dim_date()
        self.write_gold(dim_date, "dim_date")
        results["dim_date"] = dim_date.count()

        dim_customer = self.build_dim_customer()
        results["dim_customer"] = dim_customer.count()

        dim_seller = self.build_dim_seller()
        results["dim_seller"] = dim_seller.count()

        dim_product = self.build_dim_product()
        results["dim_product"] = dim_product.count()

        logger.info("=== Building Facts ===")
        fact_orders = self.build_fact_orders()
        self.write_gold(fact_orders, "fact_orders")
        results["fact_orders"] = fact_orders.count()

        fact_payments = self.build_fact_payments()
        self.write_gold(fact_payments, "fact_payments")
        results["fact_payments"] = fact_payments.count()

        fact_refunds = self.build_fact_refunds()
        self.write_gold(fact_refunds, "fact_refunds")
        results["fact_refunds"] = fact_refunds.count()

        fact_seller_ver = self.build_fact_seller_verification()
        self.write_gold(fact_seller_ver, "fact_seller_verification")
        results["fact_seller_verification"] = fact_seller_ver.count()

        logger.info("=== Gold Build Summary ===")
        for table, count in results.items():
            logger.info(f"  {table}: {count} records")
        return results


def main():
    builder = GoldBuilder()
    try:
        results = builder.run()
        empty = [t for t, c in results.items() if c == 0]
        if empty:
            logger.warning(f"Empty tables: {empty}")
    except Exception as e:
        logger.error(f"Gold build failed: {e}", exc_info=True)
        sys.exit(1)


def add_unknown_member(spark: SparkSession, path: str, schema: Dict, sk_name: str, key_col: str) -> None:
    """Insert unknown member (-1) if not exists."""
    from delta.tables import DeltaTable
    from pyspark.sql import Row
    from pyspark.sql.types import StructType
    from datetime import datetime

    if not DeltaTable.isDeltaTable(spark, path):
        return

    # Build unknown row with explicit types
    unknown_data = {sk_name: -1, key_col: "UNKNOWN"}
    for field, dtype in schema.items():
        if field not in [sk_name, key_col]:
            unknown_data[field] = None

    # Set SCD2 fields for unknown - use proper datetime object
    unknown_data["valid_from"] = datetime(1900, 1, 1, 0, 0, 0)
    unknown_data["valid_to"] = None
    unknown_data["is_current"] = True

    # Create DataFrame with explicit schema
    schema_obj = StructType([StructField(k, v, True) for k, v in schema.items()])
    unknown_df = spark.createDataFrame([Row(**unknown_data)], schema=schema_obj)

    target = DeltaTable.forPath(spark, path)
    target.alias("t").merge(
        unknown_df.alias("s"),
        f"t.{sk_name} = s.{sk_name}"
    ).whenNotMatchedInsertAll().execute()


if __name__ == "__main__":
    main()