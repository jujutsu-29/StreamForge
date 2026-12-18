"""
StreamForge Backfill DAG
Supports historical backfill for a date range with idempotent execution.
"""

from datetime import datetime, timedelta
from airflow import DAG
from streamforge_tasks import spark_task
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

default_args = {
    'owner': 'streamforge',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
}

dag = DAG(
    'backfill',
    default_args=default_args,
    description='StreamForge historical backfill pipeline',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
    max_active_runs=1,
    params={
        'start_date': Param('2026-01-01', type='string', description='Backfill start date (YYYY-MM-DD)'),
        'end_date': Param('2026-01-07', type='string', description='Backfill end date (YYYY-MM-DD)'),
    },
    tags=['streamforge', 'backfill', 'manual'],
)

# ============================================================
# Task Definitions
# ============================================================

def validate_backfill_params(**context):
    """Validate backfill parameters."""
    params = context['params']
    start_date = params.get('start_date')
    end_date = params.get('end_date')

    try:
        start = datetime.strptime(start_date, '%Y-%m-%d')
        end = datetime.strptime(end_date, '%Y-%m-%d')
        if start > end:
            raise ValueError("start_date must be <= end_date")
        if (end - start).days > 90:
            raise ValueError("Backfill range cannot exceed 90 days")
    except ValueError as e:
        if "time data" in str(e):
            raise ValueError("Invalid date format. Use YYYY-MM-DD")
        raise

    context['ti'].xcom_push(key='start_date', value=start_date)
    context['ti'].xcom_push(key='end_date', value=end_date)
    return f"Backfill validated: {start_date} to {end_date}"

validate_params = PythonOperator(
    task_id='validate_params',
    python_callable=validate_backfill_params,
    dag=dag,
)


batch = "/opt/spark-apps/batch/"
silver = spark_task(dag, "silver_build", batch + "silver_build.py", env={
    "BACKFILL_START": "{{ params.start_date }}",
    "BACKFILL_END": "{{ params.end_date }}",
})
gold = spark_task(dag, "gold_build", batch + "gold_build.py")
check = spark_task(dag, "silver_recon", batch + "silver_recon.py")
validate_params >> silver >> gold >> check
