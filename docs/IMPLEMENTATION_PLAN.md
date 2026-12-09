# StreamForge Implementation Plan

**Active Scope:** See [`docs/ACTIVE_SCOPE.md`](ACTIVE_SCOPE.md) — this is the **only** active scope for the project. Do not build, scaffold, or install dependencies for anything marked SKIPPED in that file.

---

## Module Dependencies (Tier 1 Only)

```
M0 (Repo & Environment) [DONE]
    └── M1 (Generator & Defect Log) [DONE]
            └── M2 (Kafka Layer) [DONE]
                    └── M3 (Structured Streaming to Bronze) [DONE]
                            └── M4 (Silver & Data Quality) [DONE]
                                    └── M5 (Gold Dimensional Model) [DONE]
                                            ├── M5b (Governance - PII hashing only) [DONE]
                                            └── M6 (Airflow Orchestration - 3 DAGs) [DONE]
                                                    └── M7 (AWS Execution) [TO BUILD - NEEDS APPROVAL]
                                                            └── M11 (CI/CD & Docs - Basic) [TO BUILD]
```

---

## Module Status & Effort (Tier 1)

| Module | Status | Complexity | Est. Hours | Dependencies |
|--------|--------|------------|------------|--------------|
| M0 | ✅ DONE | Low | 2-3 | None |
| M1 | ✅ DONE | Medium | 4-6 | M0 |
| M2 | ✅ DONE | Medium | 3-4 | M1 |
| M3 | ✅ DONE | High | 6-8 | M2 |
| M4 | ✅ DONE | High | 6-8 | M3 |
| M5 | ✅ DONE | High | 6-8 | M4 |
| M5b | ✅ DONE | Medium | 4-6 | M5 |
| M6 | ⚠️ PARTIAL | Medium | 4-6 | M5 |
| M7 | ⏳ TO BUILD | High | 8-10 | M6 (+ approval) |
| M11 | ⏳ TO BUILD | Medium | 4-6 | All |

**SKIPPED / NOT BUILT (Tier 2/3 — Do Not Build):**
- M7b: Real Hive on EMR
- M8: Databricks
- M9: Performance benchmarks
- M10: ML model, MLflow, PSI drift
- YAML data contracts
- metrics.yml / metrics views
- Data lineage documentation

---

## Expected Cloud Costs (Tier 1: M0-M7, M11)

| Service | Estimated Cost | Notes |
|---------|----------------|-------|
| S3 Storage | ~$0.50 | Small test datasets |
| Glue Data Catalog | ~$1.00 | Per million tables/partitions |
| Athena Queries | ~$2.00 | 5 analytical queries |
| EMR Serverless | ~$5.00 | Single Spark batch job |
| IAM/CloudWatch | ~$0.50 | Minimal |
| **Total Estimate** | **~$9.00** | Under $10 budget alert |

---

## Acceptance Commands per Module (Tier 1)

### M0: Repo and Environment
```bash
make up        # Starts Kafka, LocalStack, Postgres, Airflow, Spark in < 10 min
make down      # Stops all services cleanly
make status    # Shows all services healthy
```

### M1: Generator and Defect Log
```bash
make generate  # Generates dev (10k orders) + defect log
make verify-gen # Verifies deterministic output (same seed = same hash)
```

### M2: Kafka Layer
```bash
make kafka-topics    # Creates topics with justified partition keys
make kafka-produce   # Produces events at configurable rate
make kafka-verify    # Verifies dev/medium events produced, no loss
```

### M3: Structured Streaming to Bronze
```bash
make stream-start    # Starts streaming job
make stream-kill     # Kills job mid-run
make stream-restart  # Restarts and verifies no duplicates/gaps
make stream-reconcile # Source-to-sink reconciliation
```

### M4: Silver and Data Quality
```bash
make silver-build    # Runs Silver MERGE with deduplication
make silver-quarantine # Shows quarantine matches defect log
make silver-recon    # Reconciliation table export
make silver-rerun    # Verifies idempotent reruns
```

### M5: Gold Dimensional Model
```bash
make gold-build      # Builds fact/dim tables with SCD2
make gold-sc2-test   # Tests SCD2 with 2 changes
make gold-late-test  # Tests late-arriving fact
```

### M5b: Governance (PII Hashing Only)
```bash
make pii-scan        # Verifies no raw PII in Gold
```

### M6: Airflow Orchestration (3 DAGs)
```bash
make airflow-up      # Starts Airflow
make dag-test        # Runs DAGs with retries/backfills
make dag-fail-recover # Deliberate fail + recovery
```

### M7: AWS & Hive-style Tables
```bash
make aws-deploy      # Terraform apply (S3, Glue, IAM, budget alert)
make gold-export     # Exports Gold as partitioned Parquet to S3
make athena-query    # Runs 5 analytical queries (with partition-pruning check)
make emr-serverless  # Runs PySpark batch on EMR Serverless
make cloud-down      # Teardown with cost report
```

### M11: CI/CD & Docs (Basic)
```bash
make ci-local        # Runs lint, tests, small pipeline check
make docs-build      # Builds README, VERIFY.md, DECISIONS.md, INTERVIEW_NOTES.md
make verify-all      # Full VERIFY.md audit
```

---

## Resource Constraints (Current Machine)
- **RAM**: 15 GiB (8.3 GiB available)
- **CPU**: 12 cores
- **Disk**: 250 GiB available
- **Docker**: 29.1.3, Compose 2.40.3

## Version Pinning (Tier 1 Compatibility)
- Python: 3.11
- PySpark: 3.5.0
- Delta Lake: 3.2.0
- Kafka: 3.7.0 (KRaft mode)
- Airflow: 2.9.0
- Great Expectations: 0.18.15
- MinIO: RELEASE.2024-01-16

---

## Execution Rules
1. **One module at a time** — do not start next module until current module's PASS/FAIL table and evidence are approved.
2. **Strict scope** — only build what's in `docs/ACTIVE_SCOPE.md`.
3. **No dependencies for SKIPPED items** — M7b, M8, M9, M10 are completely out of scope.
4. **Evidence required** — every PASS/FAIL must link to files in `EVIDENCE/`.
5. **AWS requires explicit approval** — M7 cloud run only after user confirmation.