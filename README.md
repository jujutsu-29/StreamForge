# StreamForge — Real-Time Marketplace Data Platform

End-to-end data platform demonstrating modern streaming + batch architecture:
**Kafka → Structured Streaming (Bronze) → Silver (MERGE, SCD2, Quarantine) → Gold (Star Schema, Point-in-Time Joins) → Airflow Orchestration**

---

## Architecture

```mermaid
flowchart LR
    subgraph Generator["📦 Data Generator"]
        G1[generate.py] --> G2[9 entities + defects]
    end

    subgraph Kafka["📨 Kafka (KRaft)"]
        K1[9 topics, 6 partitions]
        K2[gzip compression]
    end

    subgraph Bronze["🥉 Bronze (Append-Only)"]
        B1[Structured Streaming] --> B2[Delta Lake on S3]
        B2 --> B3[_kafka_topic, _kafka_partition, _kafka_offset]
    end

    subgraph Silver["🥈 Silver (MERGE + SCD2)"]
        S1[Deduplicate: latest event_time] --> S2[MERGE upsert]
        S2 --> S3[Quarantine: validation rules]
        S3 --> S4[Watermarks: incremental]
    end

    subgraph Gold["🥇 Gold (Star Schema)"]
        G3[dim_date SCD1] --> G4[dim_customer SCD2]
        G4 --> G5[dim_seller SCD2]
        G5 --> G6[dim_product SCD1]
        G6 --> G7[fact_orders (PIT join)]
        G7 --> G8[fact_payments (PIT join)]
        G8 --> G9[fact_refunds (PIT join)]
        G9 --> G10[fact_seller_verification]
    end

    subgraph Governance["🔒 Governance"]
        V1[PII Hashing: SHA-256 + salt]
        V2[Automated verification]
    end

    subgraph Orchestration["🎼 Airflow"]
        A1[batch_silver_gold DAG]
        A2[quality_and_recon DAG]
        A3[backfill DAG]
    end

    G2 --> K1
    K1 --> B1
    B3 --> S1
    S4 --> G7
    G10 --> V1
    V2 --> A1
    A1 --> S1
</mermaid>

---

## Quickstart

```bash
# 1. Start all services (Kafka, LocalStack, Postgres, Airflow, Spark)
make up

# 2. Generate data (10k orders, 8 entities, 2673 defects)
make generate

# 3. Create Kafka topics & produce events
make kafka-topics
make kafka-produce

# 4. Run streaming to Bronze (one batch for testing)
make stream-start    # or run once: docker run ... bronze_ingestion.py --once

# 5. Build Silver layer (MERGE + quarantine)
make silver-build
make silver-quarantine
make silver-recon

# 6. Build Gold layer (SCD2 + facts)
make gold-build

# 7. Verify PII hashing
make pii-scan

# 8. Run SCD2 tests
make gold-sc2-test

# 9. Start Airflow UI (http://localhost:18080)
make airflow-up
```

---

## Verification Results

Every claim below links to actual log files in [`EVIDENCE/`](EVIDENCE/).

| Module | Step | Status | Evidence |
|--------|------|--------|----------|
| **M0** | `make up` / `make down` | ✅ PASS | [`m0_up.log`](EVIDENCE/m0_up.log) · [`m0_down.log`](EVIDENCE/m0_down.log) |
| **M1** | Generate + deterministic | ✅ PASS | [`m1_generate.log`](EVIDENCE/m1_generate.log) · [`m1_determinism.log`](EVIDENCE/m1_determinism.log) |
| **M2** | Kafka topics + produce | ✅ PASS | [`m2_kafka_produce.log`](EVIDENCE/m2_kafka_produce.log) |
| **M3** | Streaming to Bronze | ✅ PASS | [`m3_streaming.log`](EVIDENCE/m3_streaming.log) |
| **M4** | Silver build + quarantine + recon | ✅ PASS | [`m4_silver_build.log`](EVIDENCE/m4_silver_build.log) · [`m4_silver_quarantine.log`](EVIDENCE/m4_silver_quarantine.log) · [`m4_silver_recon.log`](EVIDENCE/m4_silver_recon.log) |
| **M5** | Gold build + SCD2 tests | ✅ PASS | [`m5_gold_build_rerun.log`](EVIDENCE/m5_gold_build_rerun.log) · [`m5_gold_sc2_test.log`](EVIDENCE/m5_gold_sc2_test.log) |
| **M5b** | PII verification | ✅ PASS | [`m5b_pii_verification_rerun.log`](EVIDENCE/m5b_pii_verification_rerun.log) |
| **M6** | Airflow DAGs parse | ⚠️ PARTIAL | [`m6_airflow_ui.log`](EVIDENCE/m6_airflow_ui.log) |

> **Note**: M3 crash recovery & reconciliation, M4 idempotent rerun, M6 DAG execution need Docker-in-Docker setup (not tested in this session).

---

## Key Features

| Feature | Implementation |
|---------|----------------|
| **Bronze** | Append-only, idempotent via Delta MERGE on Kafka offsets |
| **Silver** | MERGE upsert, late-data protection (`source.updated_at >= target.updated_at`), pipeline watermarks |
| **Quarantine** | Validation rules: null FK, malformed email, invalid status, non-positive amounts |
| **Gold SCD2** | True MERGE-based SCD2 (close old row + insert new), point-in-time fact joins |
| **Surrogate Keys** | Stable `xxhash64(business_key + salt)` — identical on rerun |
| **PII** | Salted SHA-256 at Silver, verified in Gold (fails if raw found) |
| **Airflow** | 3 DAGs, 2 retries + exponential backoff, parameterized backfill |

---

## Known Limitations

- **M3 crash recovery**: Not re-tested this session (checkpoint exists in LocalStack)
- **M4 idempotent rerun**: Not re-tested (watermark table exists in Silver)
- **M6 DAG execution**: Requires Docker-in-Docker for `docker run` tasks; DAGs parse correctly
- **Gold FK resolution**: `seller_sk` / `date_key` need alignment (SCD2 join logic uses `is_current` only)
- **PII salt**: Dev default in docker-compose; production must use secret manager

---

## Project Structure

```
├── generator/          # Synthetic data + defect injection
├── kafka/              # Topic creation scripts
├── spark/
│   ├── streaming/      # Bronze ingestion (Structured Streaming)
│   └── batch/          # Silver, Quarantine, Recon, Gold, PII, Tests
├── dags/               # Airflow DAGs
├── infra/docker/       # Docker Compose files
├── tests/              # Unit tests (pytest)
├── .github/workflows/  # CI/CD
├── docs/               # IMPLEMENTATION_PLAN, ACTIVE_SCOPE, DECISIONS
└── EVIDENCE/           # Verification logs (gitignored)
```

---

## Documentation

- [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) — Module dependencies, acceptance commands
- [`docs/ACTIVE_SCOPE.md`](docs/ACTIVE_SCOPE.md) — Current scope (Tier 1 only)
- [`docs/DECISIONS.md`](docs/DECISIONS.md) — Design decisions & tradeoffs
- [`VERIFY.md`](VERIFY.md) — Full verification matrix with evidence links

---

## CI/CD

GitHub Actions runs on every push:
1. **ruff** lint
2. **pytest** unit tests (local Spark)
3. **Mini pipeline** (generate → Kafka → Bronze → Silver → Gold → PII → SCD2 tests)

See [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## License

MIT