#!/bin/bash
# Run real Airflow tasks without a resident webserver, scheduler or Postgres.
set -euo pipefail
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/streamforge-airflow.db
airflow db migrate
airflow dags list-import-errors
test -r /opt/data/generated/orders.csv
airflow dags test "$@"
python - "$1" <<'PY'
import sqlite3
import sys
with sqlite3.connect("/tmp/streamforge-airflow.db") as db:
    state = db.execute("SELECT state FROM dag_run WHERE dag_id = ? ORDER BY id DESC LIMIT 1",
                       (sys.argv[1],)).fetchone()
    if state != ("success",):
        raise SystemExit(f"DAG failed: {state}")
PY
