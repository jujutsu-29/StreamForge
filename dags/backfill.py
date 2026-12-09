"""
StreamForge Backfill DAG
Supports historical backfill for a date range with idempotent execution.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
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
        'rerun': Param(False, type='boolean', description='Force rerun even if data exists'),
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
    rerun = params.get('rerun', False)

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
    context['ti'].xcom_push(key='rerun', value=rerun)
    return f"Backfill validated: {start_date} to {end_date}"

validate_params = PythonOperator(
    task_id='validate_params',
    python_callable=validate_backfill_params,
    dag=dag,
)

# Generate backfill data
generate_backfill = BashOperator(
    task_id='generate_backfill',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/generator:/app/generator '
        '-v /home/rajtilak/stuff_/data_pro/data:/app/data '
        'python:3.11-slim '
        '/bin/bash -c "pip install faker==24.1.0 pandas==2.2.0 -q && '
        'cd /app/generator && python generate.py --scale dev --seed 42 '
        '--start-date {{ ti.xcom_pull(key=\"start_date\") }} '
        '--end-date {{ ti.xcom_pull(key=\"end_date\") }}"'
    ),
    dag=dag,
)

# Produce to Kafka
produce_backfill = BashOperator(
    task_id='produce_backfill',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/generator:/app/generator '
        '-v /home/rajtilak/stuff_/data_pro/data:/app/data '
        'python:3.11-slim '
        '/bin/bash -c "pip install kafka-python==2.0.2 pandas==2.2.0 -q && '
        'cd /app/generator && python produce_to_kafka.py '
        '--bootstrap-servers kafka:9092 --rate 5000"'
    ),
    dag=dag,
)

# Run Silver build for backfill
silver_build = BashOperator(
    task_id='silver_build',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_build.py"'
    ),
    dag=dag,
)

# Run Silver quarantine for backfill
silver_quarantine = BashOperator(
    task_id='silver_quarantine',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_quarantine.py"'
    ),
    dag=dag,
)

# Run Silver reconciliation for backfill
silver_recon = BashOperator(
    task_id='silver_recon',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_recon.py"'
    ),
    dag=dag,
)

# Run Gold build for backfill
gold_build = BashOperator(
    task_id='gold_build',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/gold_build.py"'
    ),
    dag=dag,
)

# ============================================================
# Idempotent rerun verification (runs after success)
# ============================================================
silver_rerun = BashOperator(
    task_id='silver_rerun',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_build.py --full-refresh && '
        'cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_recon.py"'
    ),
    trigger_rule='all_success',
    dag=dag,
)

# ============================================================
# Task Dependencies
# ============================================================

validate_params >> generate_backfill >> produce_backfill >> silver_build
silver_build >> silver_quarantine >> silver_recon >> gold_build
silver_recon >> silver_rerun