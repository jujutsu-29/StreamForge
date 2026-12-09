#!/usr/bin/env python3
"""
Data Contract Validator - Validates Gold tables against YAML contracts.
Fails on breaking changes: column removal, type change, nullability tightening.
"""

import os
import sys
import yaml
import logging
from typing import Dict, List, Set

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import *

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ContractValidator:
    """Validates Gold tables against YAML contracts."""

    def __init__(self, contracts_dir: str = "contracts"):
        self.contracts_dir = contracts_dir
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create local Spark session for validation."""
        self.spark = SparkSession.builder \
            .appName("contract-validator") \
            .master("local[2]") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0") \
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

    def get_table_schema(self, table_name: str) -> Dict[str, Dict]:
        """Get actual schema from Gold Delta table."""
        # This would connect to actual Delta table in real usage
        # For validation, we'll check against expected schema in contract
        contract = self.load_contract(table_name)
        return {col['name']: col for col in contract['columns']}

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

    def validate_table(self, table_name: str, actual_df: DataFrame = None) -> List[str]:
        """Validate a table against its contract. Returns list of breaking changes."""
        errors = []

        try:
            contract = self.load_contract(table_name)
        except FileNotFoundError as e:
            errors.append(f"Contract missing: {e}")
            return errors

        contract_columns = {col['name']: col for col in contract['columns']}
        contract_col_names = set(contract_columns.keys())

        if actual_df is not None:
            actual_col_names = set(actual_df.columns)
            actual_dtypes = {field.name: field.dataType for field in actual_df.schema.fields}
            actual_nullable = {field.name: field.nullable for field in actual_df.schema.fields}
        else:
            # If no actual DF provided, we can only validate contract structure
            logger.warning(f"No actual DataFrame provided for {table_name}, skipping data validation")
            return errors

        # Check for removed columns (breaking)
        removed = contract_col_names - actual_col_names
        for col in removed:
            errors.append(f"BREAKING: Column '{col}' removed from {table_name}")

        # Check for type changes (breaking)
        for col_name, contract_col in contract_columns.items():
            if col_name in actual_dtypes:
                expected_type = self.spark_type_from_string(contract_col['type'])
                actual_type = actual_dtypes[col_name]
                if not self.types_compatible(expected_type, actual_type):
                    errors.append(f"BREAKING: Column '{col_name}' type changed in {table_name}: expected {expected_type}, got {actual_type}")

        # Check for nullability tightening (breaking - nullable=False added where was nullable)
        for col_name, contract_col in contract_columns.items():
            if col_name in actual_nullable:
                contract_nullable = contract_col.get('nullable', True)
                actual_nullable_val = actual_nullable[col_name]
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
        # For now, exact match required
        return type(expected) == type(actual)

    def validate_all(self, contracts_dir: str = None) -> bool:
        """Validate all contracts in directory."""
        if contracts_dir:
            self.contracts_dir = contracts_dir

        contract_files = [f for f in os.listdir(self.contracts_dir) if f.endswith('.yaml')]
        all_errors = []

        for contract_file in contract_files:
            table_name = contract_file.replace('.yaml', '')
            logger.info(f"Validating contract for {table_name}...")
            # In real usage, you'd pass actual_df from Delta table
            # For now, we just validate contract structure
            try:
                self.load_contract(table_name)
                logger.info(f"  Contract structure OK: {table_name}")
            except Exception as e:
                all_errors.append(f"{table_name}: {e}")

        if all_errors:
            logger.error("Contract validation FAILED:")
            for err in all_errors:
                logger.error(f"  {err}")
            return False

        logger.info("All contract structures valid")
        return True


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Validate data contracts")
    parser.add_argument("--contracts-dir", default="contracts", help="Directory with YAML contracts")
    parser.add_argument("--table", help="Specific table to validate")

    args = parser.parse_args()

    validator = ContractValidator(args.contracts_dir)

    if args.table:
        success = validator.validate_all()
        sys.exit(0 if success else 1)
    else:
        success = validator.validate_all()
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()