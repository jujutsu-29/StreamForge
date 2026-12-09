#!/usr/bin/env python3
"""
StreamForge Gold Layer Build - Star Schema with True SCD2 Dimensions
Builds: dim_customer (SCD2), dim_seller (SCD2), dim_product (SCD1), dim_date,
        fact_orders, fact_payments, fact_refunds, fact_seller_verification
"""

import os
import sys
import logging
from typing import Dict, List, Optional
from datetime import datetime, date

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, LongType, DateType, IntegerType, BooleanType, DoubleType
from pyspark.sql.window import Window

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


class GoldBuilder:
    """Gold layer builder with SCD2 dimensions and fact tables."""

    def __init__(self, app_name: str = "streamforge-gold-build"):
        self.app_name = app_name
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create Spark session with Delta Lake and S3 support."""
        s3_config = get_s3_config()

        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )

        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return self.spark

    def read_silver(self, topic: str) -> DataFrame:
        """Read Silver Delta table."""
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
        """Read Gold Delta table."""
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

    def get_next_sk(self, table_name: str, start_value: int = 1) -> int:
        """Get next surrogate key value for a dimension table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        sk_path = f"{base_path}/_sk_counters/{table_name}"

        try:
            counter_df = self.spark.read.format("delta").load(sk_path)
            current = counter_df.agg(F.max("value")).collect()[0][0]
            next_val = current + 1 if current else start_value
        except:
            next_val = start_value

        # Update counter
        counter_df = self.spark.createDataFrame([(next_val,)], ["value"])
        counter_df.write.format("delta").mode("overwrite").save(sk_path)

        return next_val

    # ============================================================
    # SCD2 Dimension Builders
    # ============================================================

    def build_dim_date(self) -> DataFrame:
        """Build date dimension table (SCD1)."""
        logger.info("Building dim_date...")

        from datetime import timedelta
        ref_date = datetime(2026, 1, 1).date()
        end_date = datetime(2030, 12, 31).date()

        dates = []
        current = ref_date
        while current <= end_date:
            dates.append({
                "date_key": int(current.strftime("%Y%m%d")),
                "date": current,
                "day": current.day,
                "month": current.month,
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
        """Build customer dimension with TRUE SCD2 via MERGE."""
        logger.info("Building dim_customer (SCD2)...")

        silver_df = self.read_silver("customers")
        if silver_df.count() == 0:
            logger.warning("No Silver customer data")
            return self.spark.createDataFrame([], self._get_customer_schema())

        # Get existing SCD2 table
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_customer"

        from delta.tables import DeltaTable

        # Prepare source data with SCD2 columns
        window = Window.orderBy("customer_id")
        sk_start = self.get_next_sk("dim_customer")

        source_df = silver_df.withColumn("customer_sk", F.row_number().over(window) + sk_start - 1) \
                             .withColumn("valid_from", F.col("updated_at")) \
                             .withColumn("valid_to", F.lit(None).cast(TimestampType())) \
                             .withColumn("is_current", F.lit(True)) \
                             .withColumn("_gold_ts", F.current_timestamp())

        source_df = source_df.select(
            "customer_sk", "customer_id", "email", "phone", "first_name", "last_name",
            "address", "city", "state", "zip_code", "country",
            "valid_from", "valid_to", "is_current", "_gold_ts"
        )

        # MERGE for SCD2
        if DeltaTable.isDeltaTable(self.spark, table_path):
            target_table = DeltaTable.forPath(self.spark, table_path)

            # SCD2 merge logic:
            # 1. Close existing current records that have changed
            # 2. Insert new records (new business keys or changed attributes)
            target_table.alias("target").merge(
                source_df.alias("source"),
                "target.customer_id = source.customer_id"
            ).whenMatchedUpdate(
                condition="""
                    target.is_current = true AND
                    (target.email != source.email OR
                     target.phone != source.phone OR
                     target.first_name != source.first_name OR
                     target.last_name != source.last_name OR
                     target.address != source.address OR
                     target.city != source.city OR
                     target.state != source.state OR
                     target.zip_code != source.zip_code OR
                     target.country != source.country)
                """,
                set={
                    "valid_to": "source.valid_from",
                    "is_current": "false",
                    "_gold_ts": "source._gold_ts"
                }
            ).whenNotMatchedInsertAll().execute()

            logger.info(f"dim_customer SCD2 MERGE completed")
        else:
            # First run
            source_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new dim_customer table")

        # Read back to return count
        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_customer: {result_df.count()} records")
        return result_df

    def build_dim_seller(self) -> DataFrame:
        """Build seller dimension with TRUE SCD2 via MERGE."""
        logger.info("Building dim_seller (SCD2)...")

        silver_df = self.read_silver("sellers")
        if silver_df.count() == 0:
            logger.warning("No Silver seller data")
            return self.spark.createDataFrame([], self._get_seller_schema())

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_seller"

        from delta.tables import DeltaTable

        window = Window.orderBy("seller_id")
        sk_start = self.get_next_sk("dim_seller")

        source_df = silver_df.withColumn("seller_sk", F.row_number().over(window) + sk_start - 1) \
                             .withColumn("valid_from", F.col("updated_at")) \
                             .withColumn("valid_to", F.lit(None).cast(TimestampType())) \
                             .withColumn("is_current", F.lit(True)) \
                             .withColumn("_gold_ts", F.current_timestamp())

        source_df = source_df.select(
            "seller_sk", "seller_id", "email", "phone", "business_name", "tax_id",
            "address", "city", "state", "zip_code", "country", "bank_account",
            "valid_from", "valid_to", "is_current", "_gold_ts"
        )

        # MERGE for SCD2
        if DeltaTable.isDeltaTable(self.spark, table_path):
            target_table = DeltaTable.forPath(self.spark, table_path)

            target_table.alias("target").merge(
                source_df.alias("source"),
                "target.seller_id = source.seller_id"
            ).whenMatchedUpdate(
                condition="""
                    target.is_current = true AND
                    (target.email != source.email OR
                     target.phone != source.phone OR
                     target.business_name != source.business_name OR
                     target.tax_id != source.tax_id OR
                     target.address != source.address OR
                     target.city != source.city OR
                     target.state != source.state OR
                     target.zip_code != source.zip_code OR
                     target.country != source.country OR
                     target.bank_account != source.bank_account)
                """,
                set={
                    "valid_to": "source.valid_from",
                    "is_current": "false",
                    "_gold_ts": "source._gold_ts"
                }
            ).whenNotMatchedInsertAll().execute()

            logger.info(f"dim_seller SCD2 MERGE completed")
        else:
            source_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new dim_seller table")

        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_seller: {result_df.count()} records")
        return result_df

    def build_dim_product(self) -> DataFrame:
        """Build product dimension (SCD1)."""
        logger.info("Building dim_product (SCD1)...")

        silver_df = self.read_silver("products")
        if silver_df.count() == 0:
            logger.warning("No Silver product data")
            return self.spark.createDataFrame([], self._get_product_schema())

        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/dim_product"

        window = Window.orderBy("product_id")
        sk_start = self.get_next_sk("dim_product")

        source_df = silver_df.withColumn("product_sk", F.row_number().over(window) + sk_start - 1) \
                             .withColumn("_gold_ts", F.current_timestamp())

        source_df = source_df.select(
            "product_sk", "product_id", "seller_id", "name", "description",
            "category", "subcategory", "brand", "price", "cost", "currency",
            "weight_kg", "dimensions_cm", "_gold_ts"
        )

        # SCD1: full overwrite (or MERGE with update all)
        from delta.tables import DeltaTable
        if DeltaTable.isDeltaTable(self.spark, table_path):
            target_table = DeltaTable.forPath(self.spark, table_path)
            target_table.alias("target").merge(
                source_df.alias("source"),
                "target.product_id = source.product_id"
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
            logger.info(f"dim_product SCD1 MERGE completed")
        else:
            source_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(table_path)
            logger.info(f"Created new dim_product table")

        result_df = self.spark.read.format("delta").load(table_path)
        logger.info(f"dim_product: {result_df.count()} records")
        return result_df

    # ============================================================
    # Fact Table Builders with Point-in-Time Joins
    # ============================================================

    def build_fact_orders(self) -> DataFrame:
        """Build fact_orders with point-in-time SCD2 joins."""
        logger.info("Building fact_orders...")

        orders_df = self.read_silver("orders")
        if orders_df.count() == 0:
            logger.warning("No Silver orders data")
            return self.spark.createDataFrame([], self._get_fact_orders_schema())

        # Load dimensions with point-in-time logic
        dim_customer = self.read_gold("dim_customer")
        dim_seller = self.read_gold("dim_seller")
        dim_date = self.read_gold("dim_date")
        order_items_df = self.read_silver("order_items")

        # Point-in-time join to customer SCD2
        # Join on customer_id AND order_ts BETWEEN valid_from AND valid_to (or valid_to IS NULL)
        fact_df = orders_df.alias("o").join(
            dim_customer.alias("c"),
            (F.col("o.customer_id") == F.col("c.customer_id")) &
            (F.col("o.order_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("o.order_ts") < F.col("c.valid_to"))),
            "left"
        ).select(
            "o.*", F.col("c.customer_sk").alias("customer_sk")
        )

        # Get seller from order_items, then point-in-time join to seller SCD2
        if order_items_df.count() > 0:
            oi_seller = order_items_df.groupBy("order_id").agg(F.first("seller_id").alias("seller_id"))

            fact_df = fact_df.alias("f").join(
                oi_seller.alias("oi"),
                F.col("f.order_id") == F.col("oi.order_id"),
                "left"
            ).join(
                dim_seller.alias("s"),
                (F.col("oi.seller_id") == F.col("s.seller_id")) &
                (F.col("f.order_ts") >= F.col("s.valid_from")) &
                ((F.col("s.valid_to").isNull()) | (F.col("f.order_ts") < F.col("s.valid_to"))),
                "left"
            ).select(
                "f.*", F.col("s.seller_sk").alias("seller_sk")
            )

            # Add order item aggregations
            oi_agg = order_items_df.groupBy("order_id").agg(
                F.count("order_item_id").alias("line_item_count"),
                F.sum("total_price").alias("items_total")
            )
            fact_df = fact_df.join(oi_agg, "order_id", "left")
        else:
            fact_df = fact_df.withColumn("seller_sk", F.lit(None).cast(LongType()))

        # Join date dimension
        fact_df = fact_df.withColumn("order_date", F.to_date("order_ts")) \
                         .join(dim_date, F.col("order_date") == dim_date.date, "left")

        # Stable surrogate key: hash of order_id + salt
        fact_df = fact_df.withColumn("order_sk",
            F.xxhash64(F.col("order_id"), F.lit(0x9e3779b97f4a7c15)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "order_sk", "order_id", "customer_sk", "seller_sk", "date_key",
            "order_ts", "status", "currency", "subtotal", "tax", "shipping",
            "total", "line_item_count", "items_total", "_gold_ts"
        )

        logger.info(f"fact_orders: {fact_df.count()} records")
        return fact_df

    def build_fact_payments(self) -> DataFrame:
        """Build fact_payments with point-in-time SCD2 joins."""
        logger.info("Building fact_payments...")

        payments_df = self.read_silver("payments")
        if payments_df.count() == 0:
            logger.warning("No Silver payments data")
            return self.spark.createDataFrame([], self._get_fact_payments_schema())

        dim_customer = self.read_gold("dim_customer")
        dim_date = self.read_gold("dim_date")

        # Point-in-time join to customer SCD2
        fact_df = payments_df.alias("p").join(
            dim_customer.alias("c"),
            (F.col("p.customer_id") == F.col("c.customer_id")) &
            (F.col("p.payment_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("p.payment_ts") < F.col("c.valid_to"))),
            "left"
        ).select(
            "p.*", F.col("c.customer_sk").alias("customer_sk")
        )

        # Join date dimension
        fact_df = fact_df.withColumn("payment_date", F.to_date("payment_ts")) \
                         .join(dim_date, F.col("payment_date") == dim_date.date, "left")

        # Stable surrogate key
        fact_df = fact_df.withColumn("payment_sk",
            F.xxhash64(F.col("payment_id"), F.lit(0x9e3779b97f4a7c15)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "payment_sk", "payment_id", "order_id", "customer_sk", "date_key",
            "payment_ts", "amount", "currency", "method", "status",
            "processor", "processor_txn_id", "_gold_ts"
        )

        logger.info(f"fact_payments: {fact_df.count()} records")
        return fact_df

    def build_fact_refunds(self) -> DataFrame:
        """Build fact_refunds with point-in-time SCD2 joins."""
        logger.info("Building fact_refunds...")

        refunds_df = self.read_silver("refunds")
        if refunds_df.count() == 0:
            logger.warning("No Silver refunds data")
            return self.spark.createDataFrame([], self._get_fact_refunds_schema())

        dim_customer = self.read_gold("dim_customer")
        dim_date = self.read_gold("dim_date")

        # Point-in-time join to customer SCD2
        fact_df = refunds_df.alias("r").join(
            dim_customer.alias("c"),
            (F.col("r.customer_id") == F.col("c.customer_id")) &
            (F.col("r.refund_ts") >= F.col("c.valid_from")) &
            ((F.col("c.valid_to").isNull()) | (F.col("r.refund_ts") < F.col("c.valid_to"))),
            "left"
        ).select(
            "r.*", F.col("c.customer_sk").alias("customer_sk")
        )

        # Join date dimension
        fact_df = fact_df.withColumn("refund_date", F.to_date("refund_ts")) \
                         .join(dim_date, F.col("refund_date") == dim_date.date, "left")

        # Stable surrogate key
        fact_df = fact_df.withColumn("refund_sk",
            F.xxhash64(F.col("refund_id"), F.lit(0x9e3779b97f4a7c15)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "refund_sk", "refund_id", "order_id", "payment_id", "customer_sk", "date_key",
            "refund_ts", "amount", "currency", "status", "reason", "_gold_ts"
        )

        logger.info(f"fact_refunds: {fact_df.count()} records")
        return fact_df

    def build_fact_seller_verification(self) -> DataFrame:
        """Build fact_seller_verification (verification events as fact)."""
        logger.info("Building fact_seller_verification...")

        ver_df = self.read_silver("seller_verification")
        if ver_df.count() == 0:
            logger.warning("No Silver seller_verification data")
            return self.spark.createDataFrame([], self._get_fact_seller_verification_schema())

        dim_seller = self.read_gold("dim_seller")
        dim_date = self.read_gold("dim_date")

        # Point-in-time join to seller SCD2
        fact_df = ver_df.alias("v").join(
            dim_seller.alias("s"),
            (F.col("v.seller_id") == F.col("s.seller_id")) &
            (F.col("v.verification_ts") >= F.col("s.valid_from")) &
            ((F.col("s.valid_to").isNull()) | (F.col("v.verification_ts") < F.col("s.valid_to"))),
            "left"
        ).select(
            "v.*", F.col("s.seller_sk").alias("seller_sk")
        )

        # Join date dimension
        fact_df = fact_df.withColumn("verification_date", F.to_date("verification_ts")) \
                         .join(dim_date, F.col("verification_date") == dim_date.date, "left")

        # Stable surrogate key
        fact_df = fact_df.withColumn("verification_sk",
            F.xxhash64(F.col("verification_id"), F.lit(0x9e3779b97f4a7c15)).cast(LongType())
        ).withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "verification_sk", "verification_id", "seller_id", "seller_sk", "date_key",
            "verification_ts", "stage", "documents", "notes", "_gold_ts"
        )

        logger.info(f"fact_seller_verification: {fact_df.count()} records")
        return fact_df

    def write_gold(self, df: DataFrame, table_name: str, mode: str = "overwrite") -> None:
        """Write DataFrame to Gold Delta table."""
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

    def _document_grain(self) -> Dict[str, str]:
        """Return documented grain for each fact table."""
        return {
            "fact_orders": "One row per order (order_id) with point-in-time customer/seller SCD2 joins",
            "fact_payments": "One row per payment transaction (payment_id) with point-in-time customer SCD2 join",
            "fact_refunds": "One row per refund transaction (refund_id) with point-in-time customer SCD2 join",
            "fact_seller_verification": "One row per seller verification event (verification_id) with point-in-time seller SCD2 join",
        }

    def run(self) -> Dict:
        """Run Gold build for all tables."""
        if not self.spark:
            self.create_spark_session()

        results = {}

        # Build dimensions first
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

        # Build facts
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

        # Summary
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


if __name__ == "__main__":
    main()