"""
StreamForge Quality and Reconciliation DAG
Runs: Bronze Recon -> Silver Recon -> Gold Tests -> PII Verification
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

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
    'quality_and_recon',
    default_args=default_args,
    description='StreamForge data quality and reconciliation checks',
    schedule_interval='@hourly',
    catchup=False,
    max_active_runs=1,
    tags=['streamforge', 'quality', 'reconciliation'],
)

# ============================================================
# Task Definitions
# ============================================================

bronze_recon = BashOperator(
    task_id='bronze_recon',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 streaming/reconcile_bronze.py"'
    ),
    dag=dag,
)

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

gold_sc2_test = BashOperator(
    task_id='gold_sc2_test',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/gold_sc2_test.py"'
    ),
    dag=dag,
)

pii_verification = BashOperator(
    task_id='pii_verification',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/pii_hash.py"'
    ),
    dag=dag,
)

# ============================================================
# Task Dependencies
# ============================================================

bronze_recon >> silver_recon >> gold_sc2_test >> pii_verification