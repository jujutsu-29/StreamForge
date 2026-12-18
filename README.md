# StreamForge — Real-Time Marketplace Data Platform

End-to-end data platform demonstrating modern streaming + batch architecture:
**Kafka → Structured Streaming (Bronze) → Silver (MERGE, SCD2, Quarantine) → Gold (Star Schema, Point-in-Time Joins) → Airflow Orchestration**

---

## Architecture

```mermaid
flowchart LR
    subgraph Generator["📦 Data Generator"]
        G1[generate.py] --> G2[8 entities + defects]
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
```

---

## Quickstart

Run the local development batch from the repository root with Docker Compose v2, Make and Python 3. Keep the continuous Bronze consumer stopped while running this command. Both modes share checkpoints.

```bash
make local-pipeline
```

The batch runs Spark jobs sequentially with a limit of two CPUs and 3 GiB per Spark container. Bronze processes one topic at a time in this mode. On a memory-constrained laptop, run the test suite separately after the batch finishes.

This starts Kafka and LocalStack, creates topics and buckets, regenerates the seed-42 CSV files in `data/generated/`, publishes one batch and processes all available events. It builds Silver and Gold, then checks foreign keys, quarantine, reconciliation, PII and contracts. The default salt is for synthetic local data only. Set `PII_SALT` before the first build to override it.

On fresh storage the job starts at the offsets recorded before publication. Existing Spark checkpoints take precedence. Bronze keeps prior batches. For a repeat publication, reconciliation compares new offsets with the generated input and checks all persisted business keys. LocalStack data may disappear after a restart.

- `make stream-once` drains available Kafka events and exits. Without checkpoints or explicit offsets it starts at the earliest retained events.
- `make local-check` runs the builds and checks against existing Bronze. Reconciliation uses the last saved publication offsets when available.
- `make gold-sc2-test` checks Gold directly. `make pii-scan` reads Silver and Gold without updating them.
- Find local reports under `data/evidence/` and `data/reconciliation/`. Silver validates events before deduplication and writes failed events to quarantine. Gold excludes rejected records. Order items for rejected orders remain in Silver and are counted separately during reconciliation.

## Local Airflow

Run these commands after the local pipeline has populated Bronze and the Spark dependency cache. Each command starts an isolated Airflow CLI container with a temporary SQLite metadata database and runs real Spark tasks against the shared local Delta tables. Run one command at a time.

| Command | Work performed |
|---|---|
| `make dag-test` | Incremental Silver build, validation, Gold refresh, reconciliation, key and PII checks |
| `make dag-quality-test` | Reconciliation, key checks, PII verification and schema contracts |
| `make dag-backfill-test` | Replay December 20–21, 2025 from Bronze, rebuild Gold and reconcile |
| `make dag-test-all` | Run the three workflows sequentially |

Backfill accepts inclusive `start_date` and `end_date` parameters. It filters by the configured event timestamp for each topic, preserves the incremental ingestion watermark and merges into existing Silver. It does not republish to Kafka.

For a scheduler retry test, run `make dag-fail-recover`. It starts the UI and Postgres, triggers a diagnostic task that intentionally fails once, checks that attempt two succeeds, and pauses the probe. Use `make airflow-down` after testing. The probe does not process marketplace data.

For the optional scheduler and UI, run `make airflow-up` and open http://localhost:18080. DAGs start paused. Use `make airflow-down` to stop Airflow and Postgres while preserving volumes. CLI tests are independent of the UI history.

## Local verification

With Kafka running and no other publisher active, `make stream-reconcile` compares the saved starting offsets with Kafka end offsets and distinct Bronze offsets. `make stream-recovery-test` uses a new directory under `data/recovery-*` for each run. It terminates its own driver after the Delta write, restarts against that checkpoint, and checks every offset. The regular Bronze tables and checkpoints are untouched.

The development batch published 50,939 events. Silver retained 50,203 records after quarantining 133 and removing 603 duplicates. Two order items belonged to rejected orders. Gold has 9,998 orders and 6,208 payments. Reconciliation checks all eight topics. Its Gold total counts business records and rolled-up line items, so it differs from physical table sizes.

Local verification logs are in `EVIDENCE/retry/`. The CLI Airflow containers keep JSON reports in temporary storage. Use the Makefile checks outside Airflow to refresh host JSON reports.

## Key Features

| Feature | Implementation |
|---------|----------------|
| **Bronze** | Append-only, idempotent via Delta MERGE on Kafka offsets |
| **Silver** | MERGE upsert, late-data protection (`source.updated_at >= target.updated_at`), pipeline watermarks |
| **Quarantine** | Validation rules: missing business key or required value, malformed email, invalid status, non-positive amounts |
| **Gold SCD2** | True MERGE-based SCD2 (close old row + insert new), point-in-time fact joins |
| **Surrogate Keys** | Stable `xxhash64(business_key + salt)` — identical on rerun |
| **PII** | Salted SHA-256 at Silver, verified in Gold (fails if raw found) |
| **Airflow** | 3 pipeline DAGs, a scheduler retry probe, 2 Spark task retries, parameterized backfill |

---

## Known Limitations

- **Recovery coverage** includes a driver interruption with a local Delta table and local checkpoint on the orders topic. Broker outages and LocalStack restarts are separate failure cases.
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
