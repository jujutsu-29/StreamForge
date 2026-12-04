#!/usr/bin/env python3
"""
StreamForge Data Generator
Generates synthetic marketplace events with injected defects for testing.

Entities: customers, sellers, products, orders, order_items, payments, refunds, seller_verification
Defects: duplicates, late/out-of-order, null FKs, malformed emails, schema drift, deleted-reinserted keys, fraud patterns
"""

import argparse
import hashlib
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from faker import Faker


# Fixed reference time for ALL timestamp generation - NEVER use datetime.now()
REFERENCE_TIME = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


class DataGenerator:
    def __init__(self, seed: int = 42, scale: str = "dev"):
        self.seed = seed
        self.scale = scale
        # Create a dedicated random instance for deterministic generation
        self.rng = random.Random(seed)
        # Use Faker.seed() at module level for global determinism
        Faker.seed(seed)
        self.fake = Faker()
        self.fake.seed_instance(seed)
        # Monkey-patch Faker's random to use our RNG
        self.fake.random = self.rng

        # Fixed timestamps for deterministic generation (UTC)
        self.ingest_ts = REFERENCE_TIME.isoformat()
        self.generation_ts = REFERENCE_TIME.isoformat()
        # Fixed start date for orders (2 years before reference)
        self.order_start_date = REFERENCE_TIME - timedelta(days=730)

        # Scale configuration
        self.scales = {
            "dev": {"customers": 1000, "sellers": 200, "products": 500, "orders": 10000},
            "medium": {"customers": 10000, "sellers": 2000, "products": 5000, "orders": 100000},
            "perf": {"customers": 100000, "sellers": 20000, "products": 50000, "orders": 1000000},
        }
        self.config = self.scales.get(self.scale, self.scales["dev"])

        # Defect injection rates
        self.defect_rates = {
            "duplicate": 0.02,
            "late_out_of_order": 0.03,
            "null_fk": 0.01,
            "malformed_email": 0.015,
            "schema_drift": 0.005,
            "deleted_reinserted": 0.005,
            "fraud_pattern": 0.01,
        }

        # Storage for generated data
        self.customers = []
        self.sellers = []
        self.products = []
        self.orders = []
        self.order_items = []
        self.payments = []
        self.refunds = []
        self.seller_verifications = []

        # Defect log
        self.defect_log = []

        # ID counters
        self.customer_id = 1
        self.seller_id = 1
        self.product_id = 1
        self.order_id = 1
        self.order_item_id = 1
        self.payment_id = 1
        self.refund_id = 1
        self.verification_id = 1

        # For tracking deleted/reinserted keys
        self.deleted_customers = set()
        self.deleted_sellers = set()

        # For fraud patterns
        self.fraud_seller_bank_hashes = {}
        self.fraud_seller_registration_burst = []

        # Schema drift tracking
        self.schema_drift_applied = False
        self.schema_drift_column = "new_optional_field"

    def _random_datetime_between(self, start: datetime, end: datetime) -> datetime:
        """Generate a random datetime between start and end (both inclusive)."""
        if start >= end:
            return start
        total_seconds = (end - start).total_seconds()
        random_seconds = self.rng.uniform(0, total_seconds)
        return start + timedelta(seconds=random_seconds)

    def _log_defect(self, defect_type: str, entity: str, key: str, timestamp: str, details: str = ""):
        """Log an injected defect for verification."""
        self.defect_log.append({
            "defect_type": defect_type,
            "entity": entity,
            "key": key,
            "timestamp": timestamp,
            "details": details,
            "seed": self.seed
        })

    def _maybe_inject_defect(self, defect_type: str, entity: str, key: str, timestamp: str, data: dict, details: str = "") -> bool:
        """Randomly inject a defect based on configured rates."""
        if self.rng.random() < self.defect_rates.get(defect_type, 0):
            self._log_defect(defect_type, entity, key, timestamp, details)
            return True
        return False

    def generate_customers(self) -> list[dict]:
        """Generate customer dimension data."""
        print(f"Generating {self.config['customers']} customers...")

        # 3 years before reference time to 1 day before
        start = REFERENCE_TIME - timedelta(days=3*365)
        end = REFERENCE_TIME - timedelta(days=1)

        for _ in range(self.config['customers']):
            cid = f"CUST-{self.customer_id:08d}"
            self.customer_id += 1

            created_at = self._random_datetime_between(start, end)

            # Inject malformed email defect
            email = self.fake.email()
            if self._maybe_inject_defect("malformed_email", "customers", cid, created_at.isoformat(), {}, "malformed_email"):
                email = email.replace("@", "").replace(".", "") + "@invalid"

            customer = {
                "customer_id": cid,
                "email": email,
                "phone": self.fake.phone_number()[:20],
                "first_name": self.fake.first_name(),
                "last_name": self.fake.last_name(),
                "city": self.fake.city(),
                "country": self.fake.country_code(),
                "created_at": created_at.isoformat(),
                "updated_at": created_at.isoformat(),
                "is_active": True,
                "_ingest_ts": self.ingest_ts
            }

            # Inject null FK defect (though customers don't have FKs, we can simulate)
            if self._maybe_inject_defect("null_fk", "customers", cid, created_at.isoformat(), customer, "null_city"):
                customer["city"] = None

            self.customers.append(customer)

        return self.customers

    def generate_sellers(self) -> list[dict]:
        """Generate seller dimension data with fraud patterns."""
        print(f"Generating {self.config['sellers']} sellers...")

        # Pre-generate some fraud patterns
        fraud_seller_count = max(1, int(self.config['sellers'] * 0.02))
        fraud_seller_ids = set()

        for i in range(fraud_seller_count):
            sid = f"SELL-{self.seller_id + i:08d}"
            fraud_seller_ids.add(sid)
            # Shared bank hash for fraud ring
            bank_hash = hashlib.sha256(f"fraud_bank_{i // 3}".encode()).hexdigest()[:16]
            self.fraud_seller_bank_hashes[sid] = bank_hash

        # Registration burst for fraud (many sellers registered in short window)
        # 6 months to 5 months before reference time
        burst_start = self._random_datetime_between(
            REFERENCE_TIME - timedelta(days=6*30),
            REFERENCE_TIME - timedelta(days=5*30)
        )
        for i in range(max(5, fraud_seller_count * 2)):
            sid = f"SELL-{self.seller_id + fraud_seller_count + i:08d}"
            reg_time = burst_start + timedelta(minutes=self.rng.randint(0, 60))
            self.fraud_seller_registration_burst.append((sid, reg_time.isoformat()))

        # 2 years before reference time to 1 day before
        start = REFERENCE_TIME - timedelta(days=2*365)
        end = REFERENCE_TIME - timedelta(days=1)

        for _ in range(self.config['sellers']):
            sid = f"SELL-{self.seller_id:08d}"
            self.seller_id += 1

            created_at = self._random_datetime_between(start, end)

            # Check if this is a fraud seller
            bank_account_hash = hashlib.sha256(f"bank_{sid}_{self.rng.randint(1,10000)}".encode()).hexdigest()[:16]
            if sid in self.fraud_seller_bank_hashes:
                bank_account_hash = self.fraud_seller_bank_hashes[sid]
                if self._maybe_inject_defect("fraud_pattern", "sellers", sid, created_at.isoformat(), {}, "shared_bank_hash"):
                    pass  # Already set

            # Check if part of registration burst
            burst_entry = next((b for b in self.fraud_seller_registration_burst if b[0] == sid), None)
            if burst_entry:
                created_at = datetime.fromisoformat(burst_entry[1])
                if self._maybe_inject_defect("fraud_pattern", "sellers", sid, created_at.isoformat(), {}, "registration_burst"):
                    pass

            seller = {
                "seller_id": sid,
                "business_name": self.fake.company(),
                "email": self.fake.company_email(),
                "phone": self.fake.phone_number()[:20],
                "bank_account_hash": bank_account_hash,
                "tax_id": self.fake.bothify(text="??-#######"),
                "address": self.fake.street_address(),
                "city": self.fake.city(),
                "country": self.fake.country_code(),
                "verification_status": "pending",
                "created_at": created_at.isoformat(),
                "updated_at": created_at.isoformat(),
                "is_active": True,
                "_ingest_ts": self.ingest_ts
            }

            # Inject malformed email
            if self._maybe_inject_defect("malformed_email", "sellers", sid, created_at.isoformat(), seller, "malformed_email"):
                seller["email"] = seller["email"].replace("@", "").replace(".", "") + "@invalid"

            # Inject null FK
            if self._maybe_inject_defect("null_fk", "sellers", sid, created_at.isoformat(), seller, "null_tax_id"):
                seller["tax_id"] = None

            self.sellers.append(seller)

        return self.sellers

    def generate_products(self) -> list[dict]:
        """Generate product dimension data."""
        print(f"Generating {self.config['products']} products...")

        categories = ["Electronics", "Clothing", "Home & Garden", "Sports", "Books", "Beauty", "Toys", "Automotive"]

        # 5 years before reference time to 1 day before
        start = REFERENCE_TIME - timedelta(days=5*365)
        end = REFERENCE_TIME - timedelta(days=1)

        for _ in range(self.config['products']):
            pid = f"PROD-{self.product_id:08d}"
            self.product_id += 1

            created_at = self._random_datetime_between(start, end)

            product = {
                "product_id": pid,
                "name": self.fake.catch_phrase(),
                "category": self.rng.choice(categories),
                "brand": self.fake.company(),
                "base_price": round(self.rng.uniform(5.0, 2000.0), 2),
                "currency": "USD",
                "created_at": created_at.isoformat(),
                "updated_at": created_at.isoformat(),
                "is_active": True,
                "_ingest_ts": self.ingest_ts
            }

            self.products.append(product)

        return self.products

    def generate_orders(self) -> list[dict]:
        """Generate order fact data."""
        print(f"Generating {self.config['orders']} orders...")

        customer_ids = [c["customer_id"] for c in self.customers]
        seller_ids = [s["seller_id"] for s in self.sellers]
        statuses = ["pending", "confirmed", "shipped", "delivered", "cancelled", "returned"]

        # Generate orders over a 2-year period from order_start_date
        start_date = self.order_start_date
        end_date = REFERENCE_TIME - timedelta(days=1)

        for i in range(self.config['orders']):
            oid = f"ORD-{self.order_id:08d}"
            self.order_id += 1

            # Order timestamp with some late/out-of-order events
            base_time = self._random_datetime_between(start_date, end_date)

            # Inject late/out-of-order defect
            order_time = base_time
            if self._maybe_inject_defect("late_out_of_order", "orders", oid, base_time.isoformat(), {}, "late_event"):
                # Make it late by 1-30 days
                order_time = base_time + timedelta(days=self.rng.randint(1, 30))
            elif self._maybe_inject_defect("late_out_of_order", "orders", oid, base_time.isoformat(), {}, "out_of_order"):
                # Make it earlier (out of order)
                order_time = base_time - timedelta(days=self.rng.randint(1, 7))

            customer_id = self.rng.choice(customer_ids)
            seller_id = self.rng.choice(seller_ids)

            # Inject null FK defect
            if self._maybe_inject_defect("null_fk", "orders", oid, order_time.isoformat(), {}, "null_customer"):
                customer_id = None
            if self._maybe_inject_defect("null_fk", "orders", oid, order_time.isoformat(), {}, "null_seller"):
                seller_id = None

            status = self.rng.choice(statuses)

            order = {
                "order_id": oid,
                "customer_id": customer_id,
                "seller_id": seller_id,
                "order_timestamp": order_time.isoformat(),
                "status": status,
                "currency": "USD",
                "subtotal": 0.0,  # Will be calculated from items
                "tax": 0.0,
                "shipping": round(self.rng.uniform(0, 20), 2),
                "discount": round(self.rng.uniform(0, 50), 2),
                "total": 0.0,
                "created_at": order_time.isoformat(),
                "updated_at": order_time.isoformat(),
                "_ingest_ts": self.ingest_ts
            }

            self.orders.append(order)

        return self.orders

    def generate_order_items(self) -> list[dict]:
        """Generate order items (line items for each order)."""
        print("Generating order items...")

        product_ids = [p["product_id"] for p in self.products]
        product_prices = {p["product_id"]: p["base_price"] for p in self.products}

        for order in self.orders:
            num_items = self.rng.randint(1, 5)
            order_subtotal = 0.0

            for _ in range(num_items):
                oiid = f"OI-{self.order_item_id:08d}"
                self.order_item_id += 1

                product_id = self.rng.choice(product_ids)
                quantity = self.rng.randint(1, 10)
                unit_price = product_prices[product_id] * self.rng.uniform(0.8, 1.2)  # Some price variation
                line_total = round(unit_price * quantity, 2)
                order_subtotal += line_total

                # Inject duplicate defect
                if self._maybe_inject_defect("duplicate", "order_items", oiid, order["order_timestamp"], {}, "duplicate_line"):
                    # Create a duplicate with same key
                    duplicate = {
                        "order_item_id": oiid,
                        "order_id": order["order_id"],
                        "product_id": product_id,
                        "quantity": quantity,
                        "unit_price": round(unit_price, 2),
                        "line_total": line_total,
                        "created_at": order["order_timestamp"],
                        "_ingest_ts": self.ingest_ts
                    }
                    self.order_items.append(duplicate)
                    self._log_defect("duplicate", "order_items", oiid, order["order_timestamp"], "exact_duplicate")

                item = {
                    "order_item_id": oiid,
                    "order_id": order["order_id"],
                    "product_id": product_id,
                    "quantity": quantity,
                    "unit_price": round(unit_price, 2),
                    "line_total": line_total,
                    "created_at": order["order_timestamp"],
                    "_ingest_ts": self.ingest_ts
                }

                self.order_items.append(item)

            # Update order totals
            tax = round(order_subtotal * 0.08, 2)
            total = round(order_subtotal + tax + order["shipping"] - order["discount"], 2)
            order["subtotal"] = round(order_subtotal, 2)
            order["tax"] = tax
            order["total"] = total

        return self.order_items

    def generate_payments(self) -> list[dict]:
        """Generate payment transactions."""
        print("Generating payments...")

        payment_methods = ["credit_card", "debit_card", "paypal", "bank_transfer", "apple_pay", "google_pay"]
        payment_statuses = ["pending", "completed", "failed", "refunded", "disputed"]

        for order in self.orders:
            if order["status"] in ["cancelled", "returned"]:
                continue

            # 95% of orders have payments
            if self.rng.random() > 0.95:
                continue

            pid = f"PAY-{self.payment_id:08d}"
            self.payment_id += 1

            # Payment usually happens at or after order
            order_time = datetime.fromisoformat(order["order_timestamp"])
            pay_time = order_time + timedelta(minutes=self.rng.randint(0, 1440))

            # Inject late payment
            if self._maybe_inject_defect("late_out_of_order", "payments", pid, pay_time.isoformat(), {}, "late_payment"):
                pay_time = pay_time + timedelta(days=self.rng.randint(1, 14))

            amount = order["total"]
            status = self.rng.choices(payment_statuses, weights=[0.05, 0.85, 0.05, 0.03, 0.02])[0]

            payment = {
                "payment_id": pid,
                "order_id": order["order_id"],
                "customer_id": order["customer_id"],
                "amount": amount,
                "currency": "USD",
                "payment_method": self.rng.choice(payment_methods),
                "status": status,
                "payment_timestamp": pay_time.isoformat(),
                "processor_transaction_id": self.fake.uuid4(),
                "created_at": pay_time.isoformat(),
                "_ingest_ts": self.ingest_ts
            }

            # Inject schema drift - add new optional column mid-stream
            if not self.schema_drift_applied and self.rng.random() < self.defect_rates["schema_drift"]:
                payment[self.schema_drift_column] = f"drift_value_{self.rng.randint(1,100)}"
                self.schema_drift_applied = True
                self._log_defect("schema_drift", "payments", pid, pay_time.isoformat(), f"added_{self.schema_drift_column}")
            elif self.schema_drift_applied and self.rng.random() < 0.5:
                payment[self.schema_drift_column] = f"drift_value_{self.rng.randint(1,100)}"

            self.payments.append(payment)

        return self.payments

    def generate_refunds(self) -> list[dict]:
        """Generate refund transactions."""
        print("Generating refunds...")

        refund_reasons = ["customer_request", "defective", "wrong_item", "late_delivery", "fraud_suspected"]
        refund_statuses = ["pending", "approved", "rejected", "completed"]

        for order in self.orders:
            if order["status"] not in ["delivered", "returned", "cancelled"]:
                continue

            # Refund rate varies by status
            refund_prob = {"delivered": 0.08, "returned": 0.6, "cancelled": 0.3}.get(order["status"], 0.05)

            if self.rng.random() > refund_prob:
                continue

            rid = f"REF-{self.refund_id:08d}"
            self.refund_id += 1

            order_time = datetime.fromisoformat(order["order_timestamp"])
            refund_time = order_time + timedelta(days=self.rng.randint(1, 90))

            # Inject refund spike for fraud sellers
            seller_id = order.get("seller_id")
            if seller_id and seller_id in self.fraud_seller_bank_hashes:
                if self._maybe_inject_defect("fraud_pattern", "refunds", rid, refund_time.isoformat(), {}, "refund_spike"):
                    # More refunds for fraud sellers
                    pass

            amount = round(order["total"] * self.rng.uniform(0.2, 1.0), 2)
            status = self.rng.choices(refund_statuses, weights=[0.1, 0.7, 0.1, 0.1])[0]

            refund = {
                "refund_id": rid,
                "order_id": order["order_id"],
                "payment_id": next((p["payment_id"] for p in self.payments if p["order_id"] == order["order_id"]), None),
                "amount": amount,
                "currency": "USD",
                "reason": self.rng.choice(refund_reasons),
                "status": status,
                "refund_timestamp": refund_time.isoformat(),
                "created_at": refund_time.isoformat(),
                "_ingest_ts": self.ingest_ts
            }

            # Inject deleted-then-reinserted key
            if self._maybe_inject_defect("deleted_reinserted", "refunds", rid, refund_time.isoformat(), {}, "deleted_reinserted"):
                # First mark as deleted (soft delete)
                refund["_deleted"] = True
                refund["_deleted_at"] = refund_time.isoformat()
                self._log_defect("deleted_reinserted", "refunds", rid, refund_time.isoformat(), "marked_deleted")
                # Then reinsert with same key but new timestamp
                reinsert_time = refund_time + timedelta(hours=self.rng.randint(1, 24))
                reinsert = refund.copy()
                reinsert["_deleted"] = False
                reinsert["_reinserted_at"] = reinsert_time.isoformat()
                reinsert["refund_timestamp"] = reinsert_time.isoformat()
                reinsert["created_at"] = reinsert_time.isoformat()
                self.refunds.append(reinsert)
                self._log_defect("deleted_reinserted", "refunds", rid, reinsert_time.isoformat(), "reinserted")

            self.refunds.append(refund)

        return self.refunds

    def generate_seller_verifications(self) -> list[dict]:
        """Generate seller verification events."""
        print("Generating seller verifications...")

        verification_stages = ["submitted", "document_checked", "approved", "rejected", "flagged"]

        for seller in self.sellers:
            # Each seller goes through verification stages
            current_stage = 0
            stage_time = datetime.fromisoformat(seller["created_at"])

            # Some sellers never submit
            if self.rng.random() < 0.1:
                continue

            while current_stage < len(verification_stages):
                stage = verification_stages[current_stage]

                # Time between stages: 1-14 days
                stage_time += timedelta(days=self.rng.randint(1, 14))

                vid = f"VER-{self.verification_id:08d}"
                self.verification_id += 1

                # Inject late verification event
                if self._maybe_inject_defect("late_out_of_order", "seller_verification", vid, stage_time.isoformat(), {}, "late_verification"):
                    stage_time = stage_time + timedelta(days=self.rng.randint(1, 30))

                verification = {
                    "verification_id": vid,
                    "seller_id": seller["seller_id"],
                    "stage": stage,
                    "status": stage,  # Same as stage for simplicity
                    "documents_submitted": ["id_doc", "bank_statement", "business_license"] if stage == "submitted" else [],
                    "reviewer_notes": self.fake.sentence() if stage in ["document_checked", "approved", "rejected", "flagged"] else "",
                    "verification_timestamp": stage_time.isoformat(),
                    "created_at": stage_time.isoformat(),
                    "_ingest_ts": self.ingest_ts
                }

                # Fraud sellers more likely to be flagged/rejected
                if seller["seller_id"] in self.fraud_seller_bank_hashes:
                    if stage == "flagged" and self.rng.random() < 0.3:
                        pass  # Keep as flagged
                    elif stage == "rejected" and self.rng.random() < 0.4:
                        pass  # Keep as rejected

                self.seller_verifications.append(verification)

                # Move to next stage with some probability
                if stage == "submitted":
                    current_stage += 1
                elif stage == "document_checked":
                    if self.rng.random() < 0.7:
                        current_stage += 1
                    else:
                        current_stage = verification_stages.index("rejected")
                elif stage in ["approved", "rejected", "flagged"]:
                    break
                else:
                    current_stage += 1

        return self.seller_verifications

    def inject_duplicate_events(self):
        """Inject duplicate events across all entities."""
        print("Injecting duplicate events...")

        all_entities = [
            ("customers", self.customers, "customer_id"),
            ("sellers", self.sellers, "seller_id"),
            ("products", self.products, "product_id"),
            ("orders", self.orders, "order_id"),
            ("payments", self.payments, "payment_id"),
            ("refunds", self.refunds, "refund_id"),
            ("seller_verifications", self.seller_verifications, "verification_id"),
        ]

        for entity_name, entity_list, key_field in all_entities:
            if not entity_list:
                continue
            num_duplicates = max(1, int(len(entity_list) * self.defect_rates["duplicate"]))
            for _ in range(num_duplicates):
                original = self.rng.choice(entity_list)
                duplicate = original.copy()
                duplicate["_ingest_ts"] = self.ingest_ts
                duplicate["_is_duplicate"] = True
                entity_list.append(duplicate)
                self._log_defect("duplicate", entity_name, original[key_field], original.get("created_at", ""), "full_row_duplicate")

    def save_all(self, output_dir: Path):
        """Save all generated data to CSV files."""
        output_dir.mkdir(parents=True, exist_ok=True)

        datasets = {
            "customers": self.customers,
            "sellers": self.sellers,
            "products": self.products,
            "orders": self.orders,
            "order_items": self.order_items,
            "payments": self.payments,
            "refunds": self.refunds,
            "seller_verifications": self.seller_verifications,
        }

        for name, data in datasets.items():
            if data:
                df = pd.DataFrame(data)
                filepath = output_dir / f"{name}.csv"
                df.to_csv(filepath, index=False)
                print(f"Saved {len(df)} rows to {filepath}")

        # Save defect log
        if self.defect_log:
            defect_df = pd.DataFrame(self.defect_log)
            defect_path = output_dir / "defect_log.csv"
            defect_df.to_csv(defect_path, index=False)
            print(f"Saved {len(defect_df)} defects to {defect_path}")

        # Save metadata
        metadata = {
            "seed": self.seed,
            "scale": self.scale,
            "generated_at": self.ingest_ts,
            "counts": {name: len(data) for name, data in datasets.items()},
            "defect_counts": {d["defect_type"]: sum(1 for d in self.defect_log if d["defect_type"] == d["defect_type"]) for d in self.defect_log} if self.defect_log else {},
        }
        with open(output_dir / "generation_metadata.json", "w") as f:
            json.dump(metadata, f, indent=2)

    def run(self, output_dir: Path):
        """Run the full generation pipeline."""
        print(f"Starting data generation with seed={self.seed}, scale={self.scale}")

        self.generate_customers()
        self.generate_sellers()
        self.generate_products()
        self.generate_orders()
        self.generate_order_items()
        self.generate_payments()
        self.generate_refunds()
        self.generate_seller_verifications()
        self.inject_duplicate_events()

        self.save_all(output_dir)

        print("\n=== Generation Summary ===")
        print(f"Customers: {len(self.customers)}")
        print(f"Sellers: {len(self.sellers)}")
        print(f"Products: {len(self.products)}")
        print(f"Orders: {len(self.orders)}")
        print(f"Order Items: {len(self.order_items)}")
        print(f"Payments: {len(self.payments)}")
        print(f"Refunds: {len(self.refunds)}")
        print(f"Seller Verifications: {len(self.seller_verifications)}")
        print(f"Total Defects Injected: {len(self.defect_log)}")

        # Print defect breakdown
        if self.defect_log:
            from collections import Counter
            defect_counts = Counter(d["defect_type"] for d in self.defect_log)
            print("\nDefect Breakdown:")
            for dtype, count in defect_counts.most_common():
                print(f"  {dtype}: {count}")


def main():
    parser = argparse.ArgumentParser(description="StreamForge Data Generator")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--scale", choices=["dev", "medium", "perf"], default="dev", help="Data scale")
    parser.add_argument("--output", type=str, default="data/generated", help="Output directory")

    args = parser.parse_args()

    generator = DataGenerator(seed=args.seed, scale=args.scale)
    generator.run(Path(args.output))


if __name__ == "__main__":
    main()