#!/usr/bin/env python3
"""
Data Contract Validator - Validates Gold tables against YAML contracts.
Fails on breaking changes: column removal, type change, nullability tightening.
Reads actual Delta table schema and compares to YAML contract.
"""

import os
import sys
import yaml
import logging
from typing import Dict, List

from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DataType, DateType, DoubleType, IntegerType, LongType, StringType, TimestampType

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ContractValidator:
    """Validates Gold tables against YAML contracts by reading actual Delta tables."""

    def __init__(self, contracts_dir: str = "contracts", gold_base_path: str = None):
        self.contracts_dir = contracts_dir
        self.gold_base_path = gold_base_path
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create Spark session with Delta Lake and S3 support."""
        self.spark = SparkSession.builder \
            .appName("contract-validator") \
            .master("local[2]") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470") \
            .config("spark.hadoop.fs.s3a.endpoint", "http://localstack:4566") \
            .config("spark.hadoop.fs.s3a.access.key", "test") \
            .config("spark.hadoop.fs.s3a.secret.key", "test") \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")
        return self.spark

    def load_contract(self, table_name: str) -> Dict:
        """Load YAML contract for a table."""
        contract_path = os.path.join(self.contracts_dir, f"{table_name}.yaml")
        if not os.path.exists(contract_path):
            raise FileNotFoundError(f"Contract not found: {contract_path}")
        with open(contract_path, 'r') as f:
            return yaml.safe_load(f)

    def spark_type_from_string(self, type_str: str):
        """Convert string type to Spark DataType."""
        type_map = {
            'BIGINT': LongType(),
            'STRING': StringType(),
            'INTEGER': IntegerType(),
            'DOUBLE': DoubleType(),
            'BOOLEAN': BooleanType(),
            'TIMESTAMP': TimestampType(),
            'DATE': DateType(),
        }
        return type_map.get(type_str.upper(), StringType())

    def get_actual_schema(self, table_name: str) -> Dict:
        """Read actual schema from Gold Delta table."""
        if not self.gold_base_path:
            raise ValueError("gold_base_path not set")

        table_path = f"{self.gold_base_path}/{table_name}"
        try:
            df = self.spark.read.format("delta").load(table_path)
            return {field.name: {"type": field.dataType, "nullable": field.nullable}
                    for field in df.schema.fields}
        except Exception as e:
            logger.warning(f"Could not read Gold table {table_name}: {e}")
            return {}

    def validate_table(self, table_name: str) -> List[str]:
        """Validate a table against its contract. Returns list of breaking changes."""
        errors = []

        try:
            contract = self.load_contract(table_name)
        except FileNotFoundError as e:
            errors.append(f"Contract missing: {e}")
            return errors

        contract_columns = {col['name']: col for col in contract['columns']}
        contract_col_names = set(contract_columns.keys())

        # Get actual schema from Gold Delta table
        actual_schema = self.get_actual_schema(table_name)
        if not actual_schema:
            errors.append(f"Gold table {table_name} not found or empty")
            return errors

        actual_col_names = set(actual_schema.keys())

        # Check for removed columns (breaking)
        removed = contract_col_names - actual_col_names
        for col in removed:
            errors.append(f"BREAKING: Column '{col}' removed from {table_name}")

        # Check for type changes (breaking)
        for col_name, contract_col in contract_columns.items():
            if col_name in actual_schema:
                expected_type = self.spark_type_from_string(contract_col['type'])
                actual_type = actual_schema[col_name]['type']
                if not self.types_compatible(expected_type, actual_type):
                    errors.append(f"BREAKING: Column '{col_name}' type changed in {table_name}: expected {expected_type}, got {actual_type}")

        # Check for nullability tightening (breaking - nullable=False added where was nullable)
        for col_name, contract_col in contract_columns.items():
            if col_name in actual_schema:
                contract_nullable = contract_col.get('nullable', True)
                actual_nullable_val = actual_schema[col_name]['nullable']
                # If contract says nullable but actual is not nullable, that's tightening
                if contract_nullable and not actual_nullable_val:
                    errors.append(f"BREAKING: Column '{col_name}' in {table_name} became NOT NULL (was nullable)")

        # Check for new columns (non-breaking - just warn)
        added = actual_col_names - contract_col_names
        for col in added:
            logger.info(f"INFO: New column '{col}' added to {table_name} (non-breaking)")

        return errors

    def types_compatible(self, expected: DataType, actual: DataType) -> bool:
        """Check if types are compatible (same base type)."""
        return type(expected) == type(actual)

    def validate_all(self, contracts_dir: str = None, gold_base_path: str = None) -> bool:
        """Validate all contracts in directory against actual Gold tables."""
        if contracts_dir:
            self.contracts_dir = contracts_dir
        if gold_base_path:
            self.gold_base_path = gold_base_path

        if not self.gold_base_path:
            raise ValueError("gold_base_path must be set")

        if not self.spark:
            self.create_spark_session()

        contract_files = [f for f in os.listdir(self.contracts_dir) if f.endswith('.yaml')]
        all_errors = []

        for contract_file in contract_files:
            table_name = contract_file.replace('.yaml', '')
            logger.info(f"Validating contract for {table_name}...")
            try:
                errors = self.validate_table(table_name)
                if errors:
                    all_errors.extend(errors)
                    logger.error(f"  {table_name}: {len(errors)} breaking changes")
                else:
                    logger.info(f"  {table_name}: OK")
            except Exception as e:
                all_errors.append(f"{table_name}: {e}")

        if all_errors:
            logger.error("Contract validation FAILED:")
            for err in all_errors:
                logger.error(f"  {err}")
            return False

        logger.info("All contract validations passed")
        return True


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Validate data contracts against Gold Delta tables")
    parser.add_argument("--contracts-dir", default="contracts", help="Directory with YAML contracts")
    parser.add_argument("--gold-path", required=True, help="Path to Gold Delta tables (e.g., s3a://gold or local path)")
    parser.add_argument("--table", help="Specific table to validate")

    args = parser.parse_args()

    validator = ContractValidator(args.contracts_dir, args.gold_path)

    if args.table:
        if not validator.spark:
            validator.create_spark_session()
        errors = validator.validate_table(args.table)
        if errors:
            for err in errors:
                logger.error(err)
            sys.exit(1)
        else:
            logger.info(f"{args.table}: OK")
            sys.exit(0)
    else:
        success = validator.validate_all(args.contracts_dir, args.gold_path)
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()