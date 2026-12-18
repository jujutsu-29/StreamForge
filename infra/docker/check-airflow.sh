#!/bin/bash
set -euo pipefail
for attempt in {1..60}; do
    if [[ $(docker inspect -f "{{.State.Running}}" streamforge-airflow) != true ]]; then echo "Airflow exited during startup" >&2; exit 1; fi
    if curl -fsS --max-time 4 http://127.0.0.1:18080/health 2>/dev/null |
        python3 -c 'import sys,json
s=sys.stdin.read()
if not s: sys.exit(1)
h=json.loads(s)
sys.exit(not all(h[k]["status"]=="healthy" for k in ("metadatabase","scheduler")))'
    then
        echo 'Airflow webserver, scheduler and metadata database are healthy'
        exit 0
    fi
    sleep 3
done
echo 'Airflow readiness timed out' >&2
exit 1
