"""Incremental daily Silver and Gold refresh from persisted Bronze."""
from datetime import datetime
from airflow import DAG
from streamforge_tasks import spark_task

dag = DAG("batch_silver_gold", start_date=datetime(2026, 1, 1), schedule="@daily",
          catchup=False, max_active_runs=1, max_active_tasks=1, tags=["streamforge"])
batch = "/opt/spark-apps/batch/"
silver = spark_task(dag, "silver_build", batch + "silver_build.py")
audit = spark_task(dag, "silver_quarantine", batch + "silver_quarantine.py")
gold = spark_task(dag, "gold_build", batch + "gold_build.py")
recon = spark_task(dag, "silver_recon", batch + "silver_recon.py")
keys = spark_task(dag, "gold_sc2_test", batch + "gold_sc2_test.py")
pii = spark_task(dag, "pii_hash", batch + "pii_hash.py", "--verify-only")
silver >> audit >> gold >> recon >> keys >> pii
