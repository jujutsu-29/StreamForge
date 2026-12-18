#!/bin/bash
set -euo pipefail
airflow scheduler --skip-serve-logs &
scheduler=$!
gunicorn --bind 0.0.0.0:8080 --workers 1 --timeout 120 "airflow.www.app:cached_app()" &
web=$!
trap 'kill "$scheduler" "$web" 2>/dev/null || true' EXIT
wait -n "$scheduler" "$web"
