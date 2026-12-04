#!/usr/bin/env python3
"""
StreamForge Gold Layer Build - Star Schema with SCD2 Dimensions
Builds: fact_orders, fact_payments, dim_customer (SCD2), dim_seller (SCD2), dim_product, dim_date
"""

import os
import sys
import logging
from typing import Dict, List
from datetime import datetime, date

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, LongType, DateType, IntegerType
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

        # Surrogate key counters (persisted in Delta)
        self.sk_counters = {}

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

    def build_dim_date(self) -> DataFrame:
        """Build date dimension table."""
        logger.info("Building dim_date...")

        # Generate date range from reference time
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
        """Build customer dimension with SCD2."""
        logger.info("Building dim_customer (SCD2)...")

        silver_df = self.read_silver("customers")
        if silver_df.count() == 0:
            logger.warning("No Silver customer data")
            return self.spark.createDataFrame([], self._get_customer_schema())

        # Add surrogate key and SCD2 columns
        window = Window.orderBy("customer_id")
        sk_start = self.get_next_sk("dim_customer")

        dim_df = silver_df.withColumn("customer_sk", F.row_number().over(window) + sk_start - 1) \
                         .withColumn("valid_from", F.col("created_at")) \
                         .withColumn("valid_to", F.lit(None).cast(TimestampType())) \
                         .withColumn("is_current", F.lit(True)) \
                         .withColumn("_gold_ts", F.current_timestamp())

        # Select and rename columns for Gold
        dim_df = dim_df.select(
            "customer_sk",
            "customer_id",
            "email",
            "phone",
            "first_name",
            "last_name",
            "address",
            "city",
            "state",
            "zip_code",
            "country",
            "valid_from",
            "valid_to",
            "is_current",
            "_gold_ts"
        )

        logger.info(f"dim_customer: {dim_df.count()} records")
        return dim_df

    def build_dim_seller(self) -> DataFrame:
        """Build seller dimension with SCD2."""
        logger.info("Building dim_seller (SCD2)...")

        silver_df = self.read_silver("sellers")
        if silver_df.count() == 0:
            logger.warning("No Silver seller data")
            return self.spark.createDataFrame([], self._get_seller_schema())

        window = Window.orderBy("seller_id")
        sk_start = self.get_next_sk("dim_seller")

        dim_df = silver_df.withColumn("seller_sk", F.row_number().over(window) + sk_start - 1) \
                         .withColumn("valid_from", F.col("created_at")) \
                         .withColumn("valid_to", F.lit(None).cast(TimestampType())) \
                         .withColumn("is_current", F.lit(True)) \
                         .withColumn("_gold_ts", F.current_timestamp())

        dim_df = dim_df.select(
            "seller_sk",
            "seller_id",
            "email",
            "phone",
            "business_name",
            "tax_id",
            "address",
            "city",
            "state",
            "zip_code",
            "country",
            "bank_account",
            "valid_from",
            "valid_to",
            "is_current",
            "_gold_ts"
        )

        logger.info(f"dim_seller: {dim_df.count()} records")
        return dim_df

    def build_dim_product(self) -> DataFrame:
        """Build product dimension (SCD1 - Type 1 for simplicity, but can be SCD2)."""
        logger.info("Building dim_product...")

        silver_df = self.read_silver("products")
        if silver_df.count() == 0:
            logger.warning("No Silver product data")
            return self.spark.createDataFrame([], self._get_product_schema())

        window = Window.orderBy("product_id")
        sk_start = self.get_next_sk("dim_product")

        dim_df = silver_df.withColumn("product_sk", F.row_number().over(window) + sk_start - 1) \
                         .withColumn("_gold_ts", F.current_timestamp())

        dim_df = dim_df.select(
            "product_sk",
            "product_id",
            "seller_id",
            "name",
            "description",
            "category",
            "subcategory",
            "brand",
            "price",
            "cost",
            "currency",
            "weight_kg",
            "dimensions_cm",
            "_gold_ts"
        )

        logger.info(f"dim_product: {dim_df.count()} records")
        return dim_df

    def build_fact_orders(self) -> DataFrame:
        """Build fact_orders table with surrogate keys."""
        logger.info("Building fact_orders...")

        orders_df = self.read_silver("orders")
        if orders_df.count() == 0:
            logger.warning("No Silver orders data")
            return self.spark.createDataFrame([], self._get_fact_orders_schema())

        # Load dimensions for key lookup
        dim_customer = self.read_gold("dim_customer").filter(F.col("is_current") == True).select("customer_sk", "customer_id")
        dim_seller = self.read_gold("dim_seller").filter(F.col("is_current") == True).select("seller_sk", "seller_id")
        dim_date = self.read_gold("dim_date").select("date_key", "date")

        # Join with customer dimension
        fact_df = orders_df.join(dim_customer, "customer_id", "left")

        # Get seller from order_items (orders don't have seller_id directly)
        order_items_df = self.read_silver("order_items")
        if order_items_df.count() > 0:
            # Get primary seller per order (first order_item's seller)
            oi_seller = order_items_df.groupBy("order_id").agg(F.first("seller_id").alias("seller_id"))
            fact_df = fact_df.join(oi_seller, "order_id", "left")
            # Now join seller dimension
            fact_df = fact_df.join(dim_seller, "seller_id", "left")

            # Add order item count and total
            oi_agg = order_items_df.groupBy("order_id").agg(
                F.count("order_item_id").alias("line_item_count"),
                F.sum("total_price").alias("items_total")
            )
            fact_df = fact_df.join(oi_agg, "order_id", "left")

        # Join date dimension
        fact_df = fact_df.withColumn("order_date", F.to_date("order_ts")) \
                         .join(dim_date, F.col("order_date") == dim_date.date, "left")

        fact_df = fact_df.withColumn("order_sk", F.monotonically_increasing_id()) \
                         .withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "order_sk",
            "order_id",
            "customer_sk",
            "seller_sk",
            "date_key",
            "order_ts",
            "status",
            "currency",
            "subtotal",
            "tax",
            "shipping",
            "total",
            "line_item_count",
            "items_total",
            "_gold_ts"
        )

        logger.info(f"fact_orders: {fact_df.count()} records")
        return fact_df

    def build_fact_payments(self) -> DataFrame:
        """Build fact_payments table with surrogate keys."""
        logger.info("Building fact_payments...")

        payments_df = self.read_silver("payments")
        if payments_df.count() == 0:
            logger.warning("No Silver payments data")
            return self.spark.createDataFrame([], self._get_fact_payments_schema())

        # Load dimensions for key lookup
        dim_customer = self.read_gold("dim_customer").filter(F.col("is_current") == True).select("customer_sk", "customer_id")
        dim_date = self.read_gold("dim_date").select("date_key", "date")

        # Join with dimensions
        fact_df = payments_df.join(dim_customer, "customer_id", "left") \
                            .withColumn("payment_date", F.to_date("payment_ts")) \
                            .join(dim_date, F.col("payment_date") == dim_date.date, "left")

        fact_df = fact_df.withColumn("payment_sk", F.monotonically_increasing_id()) \
                         .withColumn("_gold_ts", F.current_timestamp())

        fact_df = fact_df.select(
            "payment_sk",
            "payment_id",
            "order_id",
            "customer_sk",
            "date_key",
            "payment_ts",
            "amount",
            "currency",
            "method",
            "status",
            "processor",
            "processor_txn_id",
            "_gold_ts"
        )

        logger.info(f"fact_payments: {fact_df.count()} records")
        return fact_df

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

    def write_gold(self, df: DataFrame, table_name: str, mode: str = "overwrite") -> None:
        """Write DataFrame to Gold Delta table."""
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"

        logger.info(f"Writing Gold {table_name} to {table_path} (mode={mode})")
        df.write.format("delta").mode(mode).option("mergeSchema", "true").save(table_path)

    def _get_customer_schema(self):
        from pyspark.sql.types import StructType, StructField, LongType, StringType, TimestampType, BooleanType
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
        from pyspark.sql.types import StructType, StructField, LongType, StringType, TimestampType, BooleanType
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
        from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType, TimestampType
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
        from pyspark.sql.types import StructType, StructField, LongType, StringType, TimestampType, DoubleType, IntegerType, DateType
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
        from pyspark.sql.types import StructType, StructField, LongType, StringType, TimestampType, DoubleType, IntegerType, DateType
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

    def run(self) -> Dict:
        """Run Gold build for all tables."""
        if not self.spark:
            self.create_spark_session()

        results = {}

        # Build dimensions first (order matters for SCD2 key assignment)
        logger.info("=== Building Dimensions ===")
        dim_date = self.build_dim_date()
        self.write_gold(dim_date, "dim_date")
        results["dim_date"] = dim_date.count()

        dim_customer = self.build_dim_customer()
        self.write_gold(dim_customer, "dim_customer")
        results["dim_customer"] = dim_customer.count()

        dim_seller = self.build_dim_seller()
        self.write_gold(dim_seller, "dim_seller")
        results["dim_seller"] = dim_seller.count()

        dim_product = self.build_dim_product()
        self.write_gold(dim_product, "dim_product")
        results["dim_product"] = dim_product.count()

        # Build facts
        logger.info("=== Building Facts ===")
        fact_orders = self.build_fact_orders()
        self.write_gold(fact_orders, "fact_orders")
        results["fact_orders"] = fact_orders.count()

        fact_payments = self.build_fact_payments()
        self.write_gold(fact_payments, "fact_payments")
        results["fact_payments"] = fact_payments.count()

        # Summary
        logger.info("=== Gold Build Summary ===")
        for table, count in results.items():
            logger.info(f"  {table}: {count} records")

        return results


def main():
    builder = GoldBuilder()

    try:
        results = builder.run()
        # Check for empty tables
        empty = [t for t, c in results.items() if c == 0]
        if empty:
            logger.warning(f"Empty tables: {empty}")
    except Exception as e:
        logger.error(f"Gold build failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()