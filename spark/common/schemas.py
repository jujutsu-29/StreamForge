"""
Schema definitions for StreamForge entities.
All schemas match the generated CSV structure.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, BooleanType, TimestampType
)


CUSTOMERS_SCHEMA = StructType([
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
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


SELLERS_SCHEMA = StructType([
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
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


PRODUCTS_SCHEMA = StructType([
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
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("order_ts", TimestampType(), True),
    StructField("status", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("subtotal", DoubleType(), True),
    StructField("tax", DoubleType(), True),
    StructField("shipping", DoubleType(), True),
    StructField("total", DoubleType(), True),
    StructField("shipping_address", StringType(), True),
    StructField("billing_address", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_item_id", StringType(), False),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_price", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_source_ts", TimestampType(), True),
])


PAYMENTS_SCHEMA = StructType([
    StructField("payment_id", StringType(), False),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("payment_ts", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("method", StringType(), True),
    StructField("status", StringType(), True),
    StructField("processor", StringType(), True),
    StructField("processor_txn_id", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


REFUNDS_SCHEMA = StructType([
    StructField("refund_id", StringType(), False),
    StructField("payment_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("refund_ts", TimestampType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("status", StringType(), True),
    StructField("processor_refund_id", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


SELLER_VERIFICATION_SCHEMA = StructType([
    StructField("verification_id", StringType(), False),
    StructField("seller_id", StringType(), True),
    StructField("verification_ts", TimestampType(), True),
    StructField("status", StringType(), True),
    StructField("document_type", StringType(), True),
    StructField("document_number", StringType(), True),
    StructField("verified_by", StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_is_duplicate", BooleanType(), True),
    StructField("_source_ts", TimestampType(), True),
])


# Mapping of topic name to schema
TOPIC_SCHEMAS = {
    'customers': CUSTOMERS_SCHEMA,
    'sellers': SELLERS_SCHEMA,
    'products': PRODUCTS_SCHEMA,
    'orders': ORDERS_SCHEMA,
    'order_items': ORDER_ITEMS_SCHEMA,
    'payments': PAYMENTS_SCHEMA,
    'refunds': REFUNDS_SCHEMA,
    'seller_verification': SELLER_VERIFICATION_SCHEMA,
}