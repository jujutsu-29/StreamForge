#!/usr/bin/env python3
"""
StreamForge Gold SCD2 Test - Verifies SCD2 history preservation and late-arriving fact handling.
"""

import os
import sys
import logging
from typing import Dict

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, StringType, LongType, DateType, IntegerType, StructType, StructField

# Add common to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from common import (
    get_spark_session,
    get_delta_config,
    get_s3_config,
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class GoldSCD2Test:
    """Tests for SCD2 dimensions and late-arriving facts."""

    def __init__(self, app_name: str = "streamforge-gold-sc2-test"):
        self.app_name = app_name
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        s3_config = get_s3_config()
        self.spark = get_spark_session(
            self.app_name,
            **{f"spark.hadoop.{k}": v for k, v in s3_config.items()}
        )
        self.spark.sparkContext.setLogLevel("WARN")
        return self.spark

    def read_gold(self, table_name: str) -> DataFrame:
        delta_config = get_delta_config()
        base_path = delta_config["path"].replace("bronze", "gold")
        table_path = f"{base_path}/{table_name}"
        try:
            return self.spark.read.format("delta").load(table_path)
        except Exception as e:
            logger.warning(f"Could not read Gold {table_name}: {e}")
            return self.spark.createDataFrame([], [])

    def test_scd2_history(self) -> Dict:
        """Test that SCD2 preserves history - multiple versions per customer/seller."""
        logger.info("=== Testing SCD2 History ===")
        results = {}

        # Test dim_customer SCD2
        customer_df = self.read_gold("dim_customer")
        if customer_df.count() > 0:
            # Check for SCD2 columns
            has_scd2_cols = all(c in customer_df.columns for c in ["valid_from", "valid_to", "is_current"])
            results["dim_customer_has_scd2_cols"] = has_scd2_cols

            # Count current vs historical records
            current_count = customer_df.filter(F.col("is_current") == True).count()
            historical_count = customer_df.filter(F.col("is_current") == False).count()
            total_count = customer_df.count()

            results["dim_customer_current"] = current_count
            results["dim_customer_historical"] = historical_count
            results["dim_customer_total"] = total_count

            # Check for duplicates on business key (should have multiple versions)
            dup_check = customer_df.groupBy("customer_id").count().filter(F.col("count") > 1)
            multi_version_count = dup_check.count()
            results["dim_customer_multi_version"] = multi_version_count

            logger.info(f"dim_customer: current={current_count}, historical={historical_count}, total={total_count}, multi-version={multi_version_count}")

        # Test dim_seller SCD2
        seller_df = self.read_gold("dim_seller")
        if seller_df.count() > 0:
            has_scd2_cols = all(c in seller_df.columns for c in ["valid_from", "valid_to", "is_current"])
            results["dim_seller_has_scd2_cols"] = has_scd2_cols

            current_count = seller_df.filter(F.col("is_current") == True).count()
            historical_count = seller_df.filter(F.col("is_current") == False).count()
            total_count = seller_df.count()

            dup_check = seller_df.groupBy("seller_id").count().filter(F.col("count") > 1)
            multi_version_count = dup_check.count()

            results["dim_seller_current"] = current_count
            results["dim_seller_historical"] = historical_count
            results["dim_seller_total"] = total_count
            results["dim_seller_multi_version"] = multi_version_count

            logger.info(f"dim_seller: current={current_count}, historical={historical_count}, total={total_count}, multi-version={multi_version_count}")

        return results

    def test_late_arriving_fact(self) -> Dict:
        """Test late-arriving fact handling - fact can reference dimension that arrives later."""
        logger.info("=== Testing Late-Arriving Fact ===")
        results = {}

        fact_orders = self.read_gold("fact_orders")
        dim_customer = self.read_gold("dim_customer").filter(F.col("is_current") == True)

        if fact_orders.count() > 0 and dim_customer.count() > 0:
            # Check for orders with null customer_sk (late-arriving customer)
            null_customer_sk = fact_orders.filter(F.col("customer_sk").isNull()).count()
            total_orders = fact_orders.count()

            results["fact_orders_total"] = total_orders
            results["fact_orders_null_customer_sk"] = null_customer_sk
            results["fact_orders_late_arriving_pct"] = (null_customer_sk / total_orders * 100) if total_orders > 0 else 0

            logger.info(f"fact_orders: total={total_orders}, null customer_sk={null_customer_sk} ({results['fact_orders_late_arriving_pct']:.2f}%)")

        fact_payments = self.read_gold("fact_payments")
        if fact_payments.count() > 0 and dim_customer.count() > 0:
            null_customer_sk = fact_payments.filter(F.col("customer_sk").isNull()).count()
            total_payments = fact_payments.count()

            results["fact_payments_total"] = total_payments
            results["fact_payments_null_customer_sk"] = null_customer_sk
            results["fact_payments_late_arriving_pct"] = (null_customer_sk / total_payments * 100) if total_payments > 0 else 0

            logger.info(f"fact_payments: total={total_payments}, null customer_sk={null_customer_sk} ({results['fact_payments_late_arriving_pct']:.2f}%)")

        return results

    def test_surrogate_keys(self) -> Dict:
        """Test that surrogate keys are properly assigned and unique."""
        logger.info("=== Testing Surrogate Keys ===")
        results = {}

        tables = ["dim_customer", "dim_seller", "dim_product", "dim_date", "fact_orders", "fact_payments"]
        sk_columns = {
            "dim_customer": "customer_sk",
            "dim_seller": "seller_sk",
            "dim_product": "product_sk",
            "dim_date": "date_key",
            "fact_orders": "order_sk",
            "fact_payments": "payment_sk",
        }

        for table in tables:
            df = self.read_gold(table)
            sk_col = sk_columns.get(table)

            if df.count() > 0 and sk_col and sk_col in df.columns:
                total = df.count()
                distinct = df.select(sk_col).distinct().count()
                null_count = df.filter(F.col(sk_col).isNull()).count()

                results[f"{table}_total"] = total
                results[f"{table}_distinct_sk"] = distinct
                results[f"{table}_null_sk"] = null_count
                results[f"{table}_sk_unique"] = (total == distinct)

                logger.info(f"{table}: total={total}, distinct_sk={distinct}, null_sk={null_count}, unique={total == distinct}")

        return results

    def test_fact_foreign_keys(self) -> Dict:
        """Test fact table foreign key relationships."""
        logger.info("=== Testing Fact Foreign Keys ===")
        results = {}

        fact_orders = self.read_gold("fact_orders")
        dim_customer = self.read_gold("dim_customer")
        dim_seller = self.read_gold("dim_seller")
        dim_date = self.read_gold("dim_date")

        if fact_orders.count() > 0:
            # Check customer_sk references
            if "customer_sk" in fact_orders.columns and "customer_sk" in dim_customer.columns:
                valid_customers = fact_orders.join(dim_customer, "customer_sk", "inner").count()
                total_orders = fact_orders.count()
                results["fact_orders_fk_customer_valid"] = valid_customers
                results["fact_orders_fk_customer_invalid"] = total_orders - valid_customers

            # Check seller_sk references
            if "seller_sk" in fact_orders.columns and "seller_sk" in dim_seller.columns:
                valid_sellers = fact_orders.join(dim_seller, "seller_sk", "inner").count()
                total_orders = fact_orders.count()
                results["fact_orders_fk_seller_valid"] = valid_sellers
                results["fact_orders_fk_seller_invalid"] = total_orders - valid_sellers

            # Check date_key references
            if "date_key" in fact_orders.columns and "date_key" in dim_date.columns:
                valid_dates = fact_orders.join(dim_date, "date_key", "inner").count()
                total_orders = fact_orders.count()
                results["fact_orders_fk_date_valid"] = valid_dates
                results["fact_orders_fk_date_invalid"] = total_orders - valid_dates

        fact_payments = self.read_gold("fact_payments")
        if fact_payments.count() > 0:
            if "customer_sk" in fact_payments.columns and "customer_sk" in dim_customer.columns:
                valid_customers = fact_payments.join(dim_customer, "customer_sk", "inner").count()
                total_payments = fact_payments.count()
                results["fact_payments_fk_customer_valid"] = valid_customers
                results["fact_payments_fk_customer_invalid"] = total_payments - valid_customers

            if "date_key" in fact_payments.columns and "date_key" in dim_date.columns:
                valid_dates = fact_payments.join(dim_date, "date_key", "inner").count()
                total_payments = fact_payments.count()
                results["fact_payments_fk_date_valid"] = valid_dates
                results["fact_payments_fk_date_invalid"] = total_payments - valid_dates

        return results

    def run_all_tests(self) -> Dict:
        """Run all SCD2 and late-arriving fact tests."""
        if not self.spark:
            self.create_spark_session()

        all_results = {
            "scd2_history": self.test_scd2_history(),
            "late_arriving_fact": self.test_late_arriving_fact(),
            "surrogate_keys": self.test_surrogate_keys(),
            "fact_foreign_keys": self.test_fact_foreign_keys(),
        }

        # Overall assessment
        logger.info("\n=== Test Summary ===")
        for category, results in all_results.items():
            logger.info(f"\n{category}:")
            for key, value in results.items():
                logger.info(f"  {key}: {value}")

        return all_results


def main():
    test = GoldSCD2Test()

    try:
        results = test.run_all_tests()

        # Save results
        import json
        os.makedirs("/opt/data/evidence", exist_ok=True)
        with open("/opt/data/evidence/gold_sc2_test.json", "w") as f:
            json.dump(results, f, indent=2, default=str)

        logger.info("Test results saved to /opt/data/evidence/gold_sc2_test.json")

    except Exception as e:
        logger.error(f"Test failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()