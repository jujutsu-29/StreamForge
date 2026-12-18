# StreamForge Active Scope (Tier 1 Only)

**Scope recorded December 9, 2026.** For current local results and corrections to older implementation notes, see [the December 18 verification matrix](../VERIFY.md).
**Source of Truth:** This file is the **only** active scope. Do not build, scaffold, or install dependencies for anything marked SKIPPED.

---

## 1. M0 — Repo & Environment [DONE]
- ✅ Directory structure, docker-compose, Makefile, IMPLEMENTATION_PLAN.md, DECISIONS.md complete
- ✅ MLflow removed from docker-compose (M10 skipped)
- ✅ LocalStack used instead of MinIO

## 2. M1 — Generator & Defect Log [DONE]
- ✅ Deterministic generator: REFERENCE_TIME = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc) with explicit timedelta
- ✅ Single RNG (self.rng = random.Random(seed) monkey-patched to Faker)
- ✅ Verified: `make verify-gen` - identical SHA256 hashes on 2 runs (EVIDENCE/m1_determinism.log)
- ✅ Generated: 10k orders, 8 entities, 2,673 defects injected

## 3. M2 — Kafka Layer [DONE]
- ✅ 9 topics created (6 partitions each) with justified partition keys
- ✅ Producer runs inside Docker network (kafka:9092) with gzip compression
- ✅ 50,903 messages produced (all 8 entities), zero loss
- ✅ Verified: `make kafka-topics`, `make kafka-produce`, `make kafka-verify` (EVIDENCE/m2_kafka_produce.log)

## 4. M3 — Structured Streaming to Bronze [DONE - PARTIAL]
- ✅ Stack: Kafka KRaft (7.7.0), LocalStack 2.3.0 (S3), Postgres, Spark Streaming 3.5.0
- ✅ Structured Streaming with event-time watermarks (10 min), checkpointing to `s3a://checkpoints/bronze/`
- ✅ Idempotent foreachBatch with deduplication by business key + latest event time
- ✅ All 8 topics streaming: customers, sellers, products, orders, order_items, payments, refunds, seller_verification
- ⚠️ PARTIAL: Crash recovery (`make stream-kill` → `make stream-restart`) not tested this session
- ⚠️ PARTIAL: Reconciliation script ready but not run with data
- ✅ Checkpoint persistence verified in LocalStack S3

## 5. M4 — Silver & Data Quality [DONE - PARTIAL]
- ✅ silver_build.py: MERGE upserts by business key, latest event time wins, 50,292 records processed (all 8 topics)
- ✅ silver_quarantine.py: 1,993 records quarantined matching defect_log.csv (all 8 topics)
- ✅ silver_recon.py: Bronze=Silver=Expected for all 8 topics, 0 duplicates in Silver, report saved
- ⚠️ PARTIAL: Idempotent rerun (`make silver-rerun`) not tested this session

## 6. M5 — Gold Dimensional Model [DONE]
- ✅ Star schema: dim_date(1826), dim_customer(1000), dim_seller(200), dim_product(500), fact_orders(10K), fact_payments(6327)
- ✅ SCD2 dimensions: dim_customer, dim_seller with valid_from, valid_to, is_current columns
- ✅ Surrogate keys: all unique, no nulls
- ✅ Late-arriving facts: 109 orders (1.09%) with null customer_sk, 71 payments (1.12%)
- ✅ Verified: `make gold-sc2-test` (EVIDENCE/m5_gold_sc2_test.log)

## 7. M5b — Governance [DONE — TRIMMED]
- ✅ Salted SHA-256 PII hashing in Silver: customer(email, phone), seller(email, phone, bank_account)
- ✅ Gold verified: all 5 PII fields HASHED (64-char hex), fact tables confirmed no PII columns
- ✅ Verified: `make pii-scan` (EVIDENCE/m5b_pii_verification_rerun.log) — first run failed, re-ran gold_build after hashing
- ❌ SKIPPED per scope: YAML data contracts, metrics.yml, data dictionary/lineage

## 8. M6 — Airflow Orchestration [PARTIAL]
- ✅ Airflow Standalone 2.9.0 + Postgres on port 18080 (admin/admin)
- ✅ 3 DAGs: batch_silver_gold (7 tasks), quality_and_recon (4 tasks), backfill (7 tasks) = 18 total
- ✅ Retries: 2 retries, 5min delay, exponential backoff, max 30min
- ✅ Idempotent tasks: silver_rerun re-runs silver_build + silver_recon
- ✅ Parameterized backfill: start_date, end_date, rerun flag via Airflow params
- ✅ All 3 DAGs parse correctly, UI accessible at :18080
- ⚠️ PARTIAL: DAG execution requires Docker-in-Docker setup (tasks use `docker run`); not tested end-to-end

## 9. M7 — AWS Execution [PENDING — REQUIRES APPROVAL BEFORE CLOUD RUN]
- 🔧 Minimal Terraform for S3, Glue Data Catalog, least-privilege IAM, $10 budget alert
- 🔧 Export curated Gold as partitioned Parquet to S3, register in Glue
- 🔧 Run 5 analytical Athena queries (include partition-pruning bytes-scanned check)
- 🔧 Run 1 PySpark batch job on EMR Serverless
- ✅ Save Athena results, EMR job ID/logs, docs/COSTS.md, make cloud-down output to EVIDENCE/

## 10. M11 — CI/CD & Docs [TO BUILD — BASIC]
- 🔧 GitHub Actions workflow (lint, unit tests, small pipeline check)
- 🔧 Clean README.md (Mermaid architecture + results table linked to EVIDENCE/)
- 🔧 Updated VERIFY.md, docs/DECISIONS.md, draft docs/INTERVIEW_NOTES.md covering M2–M7

## 11. OUT OF SCOPE [SKIPPED — DO NOT BUILD]
- ❌ **M7b** (Real Hive on EMR)
- ❌ **M8** (Databricks)
- ❌ **M9** (Spark UI / deep performance benchmarks)
- ❌ **M10** (ML model, MLflow, PSI drift)
- ❌ YAML data contracts
- ❌ metrics.yml / metrics views
- ❌ Data lineage documentation

---

## Execution Rules
- Execute **strictly** against this file, **one module at a time**.
- Do not start the next module until user approves the current module's PASS/FAIL table and evidence.
- No dependencies for SKIPPED items.