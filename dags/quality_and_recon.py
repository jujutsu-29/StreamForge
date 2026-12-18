"""Read-only checks for the current local batch."""
from datetime import datetime
from airflow import DAG
from streamforge_tasks import spark_task

dag = DAG("quality_and_recon", start_date=datetime(2026, 1, 1), schedule="@hourly",
          catchup=False, max_active_runs=1, max_active_tasks=1, tags=["streamforge"])
batch = "/opt/spark-apps/batch/"
recon = spark_task(dag, "silver_recon", batch + "silver_recon.py")
keys = spark_task(dag, "gold_sc2_test", batch + "gold_sc2_test.py")
pii = spark_task(dag, "pii_verification", batch + "pii_hash.py", "--verify-only")
contracts = spark_task(dag, "contracts", "/opt/contracts/validator.py",
                       "--contracts-dir /opt/contracts --gold-path s3a://gold")
recon >> keys >> pii >> contracts
