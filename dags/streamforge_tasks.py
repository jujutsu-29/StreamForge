"""Local Spark submission shared by StreamForge DAGs."""
from datetime import timedelta
from airflow.operators.bash import BashOperator


def spark_task(dag, task_id, script, args="", env=None):
    # Scripts and arguments are constants defined in the DAG, never user input.
    return BashOperator(
        dag=dag, task_id=task_id, retries=2, retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=30), append_env=True, env=env or {},
        bash_command="""set -eo pipefail
        jars=/opt/spark-apps/ivy2/jars
        test -f "$jars/io.delta_delta-spark_2.12-3.2.0.jar"
        export PYTHONPATH="$jars/io.delta_delta-spark_2.12-3.2.0.jar:${PYTHONPATH:-}"
        exec /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 768m \\
          --conf spark.ui.enabled=false --conf spark.databricks.delta.snapshotPartitions=4 \\
          --jars "$(printf '%s,' "$jars"/*.jar | sed 's/,$//')" """ + script + " " + args,
    )
