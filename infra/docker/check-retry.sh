#!/bin/bash
set -euo pipefail
dag=streamforge_retry_probe
run=probe_$(date +%s)
cli() { docker exec streamforge-airflow airflow "$@"; }
cli dags unpause "$dag"
trap 'cli dags pause "$dag"' EXIT
cli dags trigger "$dag" --run-id "$run"
for attempt in {1..60}; do
    result=$(docker exec streamforge-postgres psql -U airflow -Atc "SELECT state,try_number FROM task_instance WHERE dag_id='$dag' AND run_id='$run' AND task_id='retry_once'")
    echo "$result"
    case "$result" in
        'success|2') exit 0 ;;
        failed*|success*) exit 1 ;;
    esac
    sleep 3
done
exit 1
