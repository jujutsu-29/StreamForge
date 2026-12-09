# StreamForge - Design Decisions & Tradeoffs

## M2: Kafka Partition Key Rationale

| Topic | Partitions | Partition Key | Justification |
|-------|------------|---------------|---------------|
| customers | 6 | customer_id | High cardinality, even distribution, enables customer-centric streaming joins |
| sellers | 6 | seller_id | High cardinality, seller-centric analytics, fraud detection by seller |
| products | 6 | product_id | Medium cardinality, product analytics, inventory tracking |
| orders | 6 | order_id | High cardinality, order-centric processing, exactly-once per order |
| order_items | 6 | order_id | Co-partitioned with orders for efficient stream-stream joins without shuffle |
| payments | 6 | order_id | Co-partitioned with orders for payment-order reconciliation |
| refunds | 6 | order_id | Co-partitioned with orders for refund-order reconciliation |
| seller_verification | 6 | seller_id | Seller-centric, enables verification state tracking per seller |
| dead_letter | 6 | key (original) | Preserves original partitioning for replay |

**Partition Count Decision (6):**
- Matches available CPU cores (12) / 2 for parallelism headroom
- Allows scaling to 6 consumer instances per topic
- Single broker in dev; would increase for production cluster

## M3: Streaming Checkpoint & Watermark Decisions

### Watermark Configuration
- **Watermark Delay**: 10 minutes (late data threshold)
- **Rationale**: Business requirement - orders can be updated within 10 min of creation; payment confirmations may arrive late
- **Tradeoff**: Larger watermark = more late data handled but higher state memory; 10 min balances completeness vs resource usage

### Checkpointing
- **Interval**: 30 seconds
- **Mode**: Exactly-once (via foreachBatch + Delta transaction)
- **Location**: LocalStack S3 `s3a://checkpoints/streaming/`
- **Tradeoff**: Frequent checkpoints = faster recovery but more S3 API costs; 30s is reasonable for dev

### Failure Recovery Semantics
**What we guarantee:**
1. No duplicate events in Bronze (deduplication via Kafka offset + Delta transaction)
2. No gaps in processed offsets (checkpoint tracks last committed offset)
3. Idempotent foreachBatch writes (using Delta MERGE with business key)

**What we DON'T guarantee (documented limitation):**
- End-to-end exactly-once: If foreachBatch write succeeds but checkpoint commit fails, we may reprocess the batch
- Duplicate handling: Duplicate events (injected defects) are kept separate from processing retries - they have `_is_duplicate` flag
- Source-to-sink reconciliation catches any discrepancies

## M4: Silver Layer Deduplication Strategy

### Business Keys for Deduplication
| Entity | Business Key | Latest Event Time Field |
|--------|--------------|------------------------|
| customers | customer_id | updated_at |
| sellers | seller_id | updated_at |
| products | product_id | updated_at |
| orders | order_id | updated_at |
| order_items | order_item_id | created_at |
| payments | payment_id | payment_timestamp |
| refunds | refund_id | refund_timestamp |
| seller_verification | verification_id | verification_timestamp |

### Soft Delete Handling
- Deleted records have `_deleted = true` and `_deleted_at` timestamp
- MERGE updates `is_active = false` and sets `deleted_at`
- Reinserted records (same key) get new `_reinserted_at` and `is_active = true`

### Schema Evolution
- Schema drift column (`new_optional_field`) added mid-stream
- Delta Lake `mergeSchema` option enabled
- New columns default to NULL for historical records

### Quarantine Strategy
- Reject reasons: `null_fk`, `malformed_email`, `schema_drift`, `duplicate_key`, `invalid_format`
- Quarantine table partitioned by `reject_reason` and `ingest_date`
- Reconciliation compares source counts vs bronze vs silver vs quarantine

## M5: Gold Dimensional Modeling

### Surrogate Key Generation
- Using `monotonically_increasing_id()` + partition offset for distributed uniqueness
- Alternative considered: UUID (larger storage), hash (collision risk)
- Decision: Monotonic ID with partition salt for 64-bit integer keys

### SCD Type 2 Implementation
- `valid_from`: Timestamp when record becomes current
- `valid_to`: Timestamp when record expires (NULL = current)
- `is_current`: Boolean flag for easy filtering
- Surrogate key changes on every SCD2 update (new row = new key)

### Fact Table Grain
- `fact_orders`: One row per order line (order_item)
- `fact_payments`: One row per payment transaction
- Both reference dimension surrogate keys

### Late-Arriving Facts
- Late events update fact tables via MERGE on business key
- Dimension lookups use point-in-time SCD2 join (valid_from <= event_time < valid_to)
- No duplicate facts because MERGE is idempotent on business key

## M5b: Governance Decisions

### PII Hashing
- **Algorithm**: SHA-256 with salt (salt stored in secret manager, not in code)
- **Fields**: email, phone, bank_account_hash (already hashed), tax_id
- **Applied at**: Silver layer (raw Bronze keeps original for audit)
- **Verification**: Automated column-name scan + regex on values in CI

### Data Contracts
- **Format**: YAML per Gold table
- **CI Enforcement**: Breaking change = schema removal, type change, nullability tightening
- **Non-breaking**: Adding optional columns, relaxing nullability
- **Tool**: Custom Python validator (lightweight, no external dependency)

### Metrics Definitions (metrics.yml)
- **GMV**: SUM(fact_orders.line_total) WHERE order_status != 'cancelled'
- **Net Revenue**: GMV - SUM(fact_refunds.amount) - SUM(fact_orders.discount)
- **Refund Rate**: COUNT(refunds) / COUNT(orders) WHERE order_status = 'delivered'
- **Seller Approval Rate**: COUNT(seller_verification.stage='approved') / COUNT(seller_verification.stage='submitted')
- Each implemented as a governed view with explicit SQL definition

## M6: Airflow Orchestration

### Why Streaming Jobs Are NOT Managed by Airflow
- Structured Streaming jobs are long-running services
- Airflow is for batch orchestration (finite tasks with clear start/end)
- Streaming jobs managed via systemd/K8s with health checks
- Airflow triggers batch Silver→Gold, quality checks, backfills, model scoring

### DAG Design
- `batch_silver_gold`: Daily incremental Silver→Gold (idempotent MERGE)
- `quality_and_recon`: Post-batch quality validation + reconciliation
- `backfill`: Parameterized date range, uses same idempotent logic
- `model_scoring`: Weekly seller risk scoring

### Retry & SLA
- Retries: 2 with exponential backoff (5min, 15min)
- SLA: 4 hours for daily DAG, 1 hour for quality DAG
- Failure alert: Log + email stub (configured in Airflow UI)

## M7: AWS & Athena Decisions

### Athena on Parquet (NOT Delta)
- Export Gold as partitioned Parquet to S3
- Register in Glue Data Catalog with Hive-compatible partitioning
- Query via Athena (standard SQL, not HiveQL)
- **Reason**: Athena Delta support is limited/expensive; Parquet is native and cheaper

### Partitioning Strategy
- Partition by `ingest_date` (YYYY-MM-DD) for all Gold tables
- Additional partition by `seller_id` hash for fact tables (high cardinality)
- Enables partition pruning for time-range queries

### EMR Serverless
- Single PySpark batch job for Gold rebuild/backfill
- Minimal capacity: 2 workers, 4 vCPU, 16GB each
- Job timeout: 30 minutes
- Cost optimization: Spot instances, auto-terminate

### IAM Least Privilege
- Separate roles for: Airflow, EMR Serverless, Athena, Glue
- S3 bucket policies restrict to specific prefixes
- No wildcard permissions

## M9: Performance Optimizations

### Experiments to Document
1. **Partitioning/Clustering**: Compare query time with/without partition pruning
2. **Small File Compaction**: OPTIMIZE ZORDER BY on high-cardinality columns
3. **Broadcast vs Shuffle Join**: Dimension broadcast threshold tuning

### Cost Controls
- S3 Lifecycle: Bronze 30 days → IA, Silver 90 days → IA, Gold 365 days → Glacier
- Athena: Workgroup with 10TB query limit
- Budget alert: $10/month (not hard cap)

## M10: ML Decisions

### Time-Based Split
- **Train**: Events before 2024-06-01
- **Test**: Events 2024-06-01 to 2024-09-01
- **No leakage**: Features computed ONLY from events before prediction timestamp
- **SCD2 Protection**: Point-in-time joins prevent future seller status from leaking

### PSI Monitoring
- Features monitored: `refund_rate`, `order_velocity`, `shared_bank_hash_count`
- Threshold: PSI > 0.2 flags drift
- Computed monthly on latest batch vs training distribution

## M11: CI/CD Decisions

### Pipeline Stages
1. **Lint**: ruff (fast, replaces flake8+black+isort)
2. **Unit Tests**: pytest with Spark local mode
3. **Contract Check**: Data contract validation
4. **Integration Test**: Mini pipeline (generate → Kafka → Bronze → Silver → Gold) with 100 records

### Docker Strategy
- Single multi-stage Dockerfile for all Spark jobs
- Base: bitnami/spark:3.5.0
- Python deps installed via pip in build
- Airflow uses official image with extra pip packages

---

## Shortcuts Taken (Documented for Honesty)

1. **Single Kafka Broker**: Dev only; production needs 3+ brokers
2. **No Schema Registry Enforcement**: JSON schemas validated in code only
3. **Local MinIO instead of S3**: Dev only; M7 uses real S3
4. **No Real Hive on EMR (M7b)**: Marked NOT RUN
5. **Databricks Free Edition (M8)**: Not attempted yet; check limits
6. **ML on Synthetic Data (M10)**: Results not meaningful; marked accordingly
7. **Airflow LocalExecutor**: Not Celery/K8s executor
8. **No TLS/mTLS**: Dev environment only
9. **No Real Monitoring**: Just logs; no Prometheus/Grafana
10. **Simplified Fraud Labels**: Generator-injected flags, not real investigation outcomes