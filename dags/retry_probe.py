"""Manual scheduler check. No pipeline data or external systems are touched."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def fail_first_try(ti, **context):
    if ti.try_number == 1:
        raise RuntimeError("Intentional first attempt failure")
    return ti.try_number


with DAG("streamforge_retry_probe", schedule=None, catchup=False,
         start_date=datetime(2026, 1, 1), tags=["streamforge", "diagnostic"]) as dag:
    PythonOperator(task_id="retry_once", python_callable=fail_first_try,
                   retries=1, retry_delay=timedelta(seconds=5))
