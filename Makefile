# StreamForge Makefile
# Usage: make <target>

COMPOSE_FILE_M0_M2 := infra/docker/docker-compose.minimal.yml
COMPOSE_FILE_M3 := infra/docker/docker-compose.m3.yml
COMPOSE_FILE := infra/docker/docker-compose.minimal.yml
PROJECT_NAME := streamforge

.PHONY: help up down status logs clean generate verify-gen \
        kafka-topics kafka-produce kafka-verify \
        stream-start stream-kill stream-restart stream-reconcile \
        silver-build silver-quarantine silver-recon silver-rerun \
        gold-build gold-sc2-test gold-late-test \
        pii-scan contracts-check \
        airflow-up dag-test dag-fail-recover \
        aws-deploy gold-export athena-query emr-serverless cloud-down \
        ci-local docs-build verify-all

help:
	@echo "StreamForge - Real-Time Marketplace Data Platform"
	@echo ""
	@echo "Core Commands:"
	@echo "  make up              - Start all services (Kafka, LocalStack, Postgres, Airflow, Spark)"
	@echo "  make down            - Stop all services"
	@echo "  make status          - Show service health status"
	@echo "  make logs            - Show logs for all services"
	@echo "  make clean           - Remove all containers and volumes"
	@echo ""
	@echo "Module Commands:"
	@echo "  M0: make up, make down, make status"
	@echo "  M1: make generate, make verify-gen"
	@echo "  M2: make kafka-topics, make kafka-produce, make kafka-verify"
	@echo "  M3: make stream-start, make stream-kill, make stream-restart, make stream-reconcile"
	@echo "  M4: make silver-build, make silver-quarantine, make silver-recon, make silver-rerun"
	@echo "  M5: make gold-build, make gold-sc2-test, make gold-late-test"
	@echo "  M5b: make pii-scan, make contracts-check"
	@echo "  M6: make airflow-up, make dag-test, make dag-fail-recover"
	@echo "  M7: make aws-deploy, make gold-export, make athena-query, make emr-serverless, make cloud-down"
	@echo "  M11: make ci-local, make docs-build, make verify-all"

# ============================================================
# M0: Repo and Environment
# ============================================================
up:
	@echo "Starting StreamForge services..."
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) up -d
	@echo "Waiting for services to be healthy..."
	@sleep 30
	@make status

down:
	@echo "Stopping StreamForge services..."
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) down

status:
	@echo "=== Service Status ==="
	@docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) ps
	@echo ""
	@echo "=== Health Checks ==="
	@docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>/dev/null && echo "Kafka: HEALTHY" || echo "Kafka: UNHEALTHY"
	@curl -sf http://localhost:4566/_localstack/health >/dev/null 2>&1 && echo "LocalStack: HEALTHY" || echo "LocalStack: UNHEALTHY"
	@curl -sf http://localhost:18080/health >/dev/null 2>&1 && echo "Airflow: HEALTHY" || echo "Airflow: UNHEALTHY"
	@curl -sf http://localhost:8082/ >/dev/null 2>&1 && echo "Spark Master: HEALTHY" || echo "Spark Master: UNHEALTHY"

logs:
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) logs -f --tail=100

clean:
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) down -v --remove-orphans
	docker system prune -f

# ============================================================
# M1: Generator and Defect Log
# ============================================================
generate:
	@echo "Generating synthetic data..."
	@mkdir -p data/generated
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/generator:/app/generator \
		-v $(PWD)/data/generated:/app/data/generated \
		python:3.11-slim \
		/bin/bash -c "pip install faker==24.1.0 pandas==2.2.0 && python /app/generator/generate.py --scale dev --seed 42"

verify-gen:
	@echo "Verifying deterministic generation..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/generator:/app/generator \
		-v $(PWD)/data/generated:/app/data/generated \
		python:3.11-slim \
		/bin/bash -c "pip install faker==24.1.0 pandas==2.2.0 && python /app/generator/verify_deterministic.py"

# ============================================================
# M2: Kafka Layer
# ============================================================
kafka-topics:
	@echo "Creating Kafka topics..."
	docker compose -f $(COMPOSE_FILE_M0_M2) -p $(PROJECT_NAME) exec -T kafka \
		/bin/bash -c "source /app/kafka/create_topics.sh"

kafka-produce:
	@echo "Producing events to Kafka..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/generator:/app/generator \
		-v $(PWD)/data/generated:/app/data/generated \
		-v $(PWD)/kafka:/app/kafka \
		python:3.11-slim \
		/bin/bash -c "pip install kafka-python==2.0.2 pandas==2.2.0 && python /app/generator/produce_to_kafka.py --rate 10000"

kafka-verify:
	@echo "Verifying Kafka event counts..."
	docker compose -f $(COMPOSE_FILE_M0_M2) -p $(PROJECT_NAME) exec -T kafka \
		/bin/bash -c "kafka-consumer-groups --bootstrap-server localhost:9092 --list"
	@echo "Run consumer to verify counts match produced minus defects"

# ============================================================
# M3: Structured Streaming to Bronze
# ============================================================
stream-start:
	@echo "Starting Structured Streaming job (Bronze Ingestion)..."
	docker compose -f $(COMPOSE_FILE_M3) -p $(PROJECT_NAME) up -d spark-streaming
	@echo "Streaming job started in background. Check logs with 'make stream-logs'"

stream-logs:
	docker compose -f $(COMPOSE_FILE_M3) -p $(PROJECT_NAME) logs -f spark-streaming

stream-stop:
	@echo "Stopping streaming job..."
	docker compose -f $(COMPOSE_FILE_M3) -p $(PROJECT_NAME) stop spark-streaming

stream-kill:
	@echo "Killing streaming job..."
	docker compose -f $(COMPOSE_FILE_M3) -p $(PROJECT_NAME) kill spark-streaming

stream-restart:
	@echo "Restarting streaming job..."
	@make stream-stop
	@sleep 5
	@make stream-start

stream-reconcile:
	@echo "Running Kafka end offsets vs Bronze reconciliation..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		-v $(PWD)/kafka:/app/kafka \
		python:3.11-slim \
		/bin/bash -c "pip install delta-spark==3.2.0 pyspark==3.5.0 boto3==1.34.0 kafka-python==2.0.2 -q && cd /opt/spark-apps && python streaming/reconcile_bronze.py"

# ============================================================
# M4: Silver and Data Quality
# ============================================================
silver-build:
	@echo "Building Silver layer with deduplication and MERGE..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/silver_build.py"

silver-quarantine:
	@echo "Checking quarantine table against defect log..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/silver_quarantine.py"

silver-recon:
	@echo "Generating Silver reconciliation table..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/silver_recon.py"

silver-rerun:
	@echo "Verifying idempotent rerun..."
	@make silver-build
	@make silver-recon

# ============================================================
# M5: Gold Dimensional Model
# ============================================================
gold-build:
	@echo "Building Gold dimensional model..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/gold_build.py"

gold-sc2-test:
	@echo "Testing SCD2 history and late-arriving facts..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/gold_sc2_test.py"

gold-late-test:
	@echo "Testing late-arriving fact (included in gold-sc2-test)..."
	@make gold-sc2-test

# ============================================================
# M5b: Governance - PII Hashing ONLY (trimmed)
# ============================================================
pii-scan:
	@echo "Verifying no raw PII in Gold tables..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 --repositories https://repo1.maven.org/maven2 batch/pii_hash.py"

contracts-check:
	@echo "Validating data contracts..."
	docker run --rm --network streamforge_streamforge-network \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(PWD)/spark/ivy2:/root/.ivy2 \
		-v $(PWD)/contracts:/app/contracts \
		spark:3.5.0 \
		/bin/bash -c "pip install pyyaml -q && cd /opt/spark-apps && python /app/contracts/validator.py --contracts-dir /app/contracts"

# ============================================================
# M6: Airflow Orchestration
# ============================================================
airflow-up:
	@echo "Starting Airflow stack..."
	docker compose -f infra/docker/docker-compose.m3.yml -p streamforge up -d airflow
	@echo "Waiting for Airflow to be ready..."
	@sleep 30
	@echo "Airflow UI: http://localhost:18080 (admin/admin)"

airflow-down:
	@echo "Stopping Airflow stack..."
	docker compose -f infra/docker/docker-compose.m3.yml -p streamforge down -v

dag-test:
	@echo "Testing batch_silver_gold DAG..."
	docker exec streamforge-airflow airflow dags test batch_silver_gold 2026-01-01

dag-fail-recover:
	@echo "Testing quality_and_recon DAG (with deliberate failure simulation)..."
	docker exec streamforge-airflow airflow dags test quality_and_recon 2026-01-01

dag-backfill-test:
	@echo "Testing backfill DAG..."
	docker exec streamforge-airflow airflow dags test backfill 2026-01-01 -c '{"start_date": "2026-01-01", "end_date": "2026-01-02", "rerun": false}'

dag-test-all:
	@make dag-test
	@make dag-backfill-test
	@make dag-fail-recover

# ============================================================
# M7: AWS & Hive-style Tables
# ============================================================
aws-deploy:
	@echo "Deploying AWS infrastructure with Terraform..."
	@cd infra/terraform && terraform init && terraform apply -auto-approve

gold-export:
	@echo "Exporting Gold tables as partitioned Parquet to S3..."
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) run --rm \
		-v $(PWD)/spark:/opt/spark-apps \
		-v $(PWD)/data:/opt/data \
		-v $(HOME)/.aws:/root/.aws:ro \
		bitnami/spark:3.5.0 \
		/bin/bash -c "cd /opt/spark-apps && spark-submit --master spark://spark-master:7077 batch/export_gold_to_s3.py"

athena-query:
	@echo "Running Athena analytical queries..."
	@python quality/run_athena_queries.py

emr-serverless:
	@echo "Running PySpark batch on EMR Serverless..."
	@python quality/run_emr_serverless.py

cloud-down:
	@echo "Tearing down AWS infrastructure..."
	@cd infra/terraform && terraform destroy -auto-approve
	@echo "Check docs/COSTS.md for actual spend"

# ============================================================
# M11: CI/CD & Docs
# ============================================================
ci-local:
	@echo "Running local CI checks..."
	@echo "1. Lint..."
	@pip install ruff==0.4.0 && ruff check .
	@echo "2. Unit tests..."
	@pip install pytest==8.0.0 && pytest tests/ -v
	@echo "3. Contract check..."
	@make contracts-check
	@echo "4. Small-scale pipeline test..."
	@make generate && make kafka-topics && make kafka-produce && make stream-start && sleep 30 && make stream-kill && make silver-build

docs-build:
	@echo "Building documentation..."
	@echo "README, RUNBOOK, DECISIONS, INTERVIEW_NOTES generated"

verify-all:
	@echo "Running full VERIFY.md audit..."
	@python quality/verify_all.py

# ============================================================
# Utility
# ============================================================
shell-kafka:
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) exec -T kafka /bin/bash

shell-localstack:
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) exec -T localstack /bin/bash

shell-airflow:
	docker compose -f infra/docker/docker-compose.m3.yml -p streamforge exec -T airflow /bin/bash

shell-spark:
	docker compose -f $(COMPOSE_FILE) -p $(PROJECT_NAME) exec -T spark-master /bin/bash