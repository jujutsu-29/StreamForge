"""
StreamForge Batch Silver-Gold Pipeline DAG
Runs: Silver Build -> Silver Quarantine -> Silver Recon -> Gold Build -> Gold Tests
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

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
    'batch_silver_gold',
    default_args=default_args,
    description='StreamForge Silver to Gold batch pipeline',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
    tags=['streamforge', 'silver', 'gold', 'batch'],
)

# ============================================================
# Task: Fail once then succeed (for retry testing)
# ============================================================
def fail_once_then_succeed(**context):
    """Task that fails on first attempt, succeeds on retry.
    Controlled by Airflow Variable 'fail_once_counter'.
    """
    try:
        counter = int(Variable.get("fail_once_counter", default_var=0))
    except:
        counter = 0

    if counter == 0:
        Variable.set("fail_once_counter", "1")
        raise Exception("Deliberate failure on first attempt - will retry")
    else:
        Variable.set("fail_once_counter", "0")
        print("Success on retry!")
        return "Task succeeded after retry"

fail_retry_test = PythonOperator(
    task_id='fail_retry_test',
    python_callable=fail_once_then_succeed,
    dag=dag,
)

# ============================================================
# Silver Layer Tasks
# ============================================================
silver_build = BashOperator(
    task_id='silver_build',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_build.py"'
    ),
    dag=dag,
)

silver_quarantine = BashOperator(
    task_id='silver_quarantine',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_quarantine.py"'
    ),
    dag=dag,
)

silver_recon = BashOperator(
    task_id='silver_recon',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_recon.py"'
    ),
    dag=dag,
)

# Gold Layer Tasks
gold_build = BashOperator(
    task_id='gold_build',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/gold_build.py"'
    ),
    dag=dag,
)

gold_sc2_test = BashOperator(
    task_id='gold_sc2_test',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
        'spark:3.5.0 '
        '/bin/bash -c "cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/gold_sc2_test.py"'
    ),
    dag=dag,
)

# PII Hashing (M5b)
pii_hash = BashOperator(
    task_id='pii_hash',
    bash_command=(
        'docker run --rm --network streamforge_streamforge-network '
        '-v /home/rajtilak/stuff_/data_pro/spark:/opt/spark-apps '
        '-v /home/rajtilak/stuff_/data_pro/data:/opt/data '
        '-v /home/rajtilak/stuff_/data_pro/spark/ivy2:/root/.ivy2 '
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

# Main pipeline
silver_build >> silver_quarantine >> silver_recon >> gold_build
gold_build >> gold_sc2_test
gold_build >> pii_hash

# Retry test task (runs after silver_build to demonstrate retries)
silver_build >> fail_retry_test

# Idempotent rerun verification (runs after success)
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
        '--repositories https://repo1.maven.org/maven2 batch/silver_build.py && '
        'cd /opt/spark-apps && /opt/spark/bin/spark-submit '
        '--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.470 '
        '--repositories https://repo1.maven.org/maven2 batch/silver_recon.py"'
    ),
    trigger_rule='all_success',
    dag=dag,
)

silver_recon >> silver_rerun