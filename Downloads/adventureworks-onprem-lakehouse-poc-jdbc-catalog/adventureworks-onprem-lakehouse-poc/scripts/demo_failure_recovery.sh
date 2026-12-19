#!/usr/bin/env bash
set -euo pipefail
DAG_ID=adventureworks_onprem_lakehouse
BATCH_ID="${BATCH_ID:-demo_batch_$(date -u +%Y%m%dT%H%M%S)}"

echo "Triggering an intentional failure after DQ succeeds..."
docker compose exec airflow-scheduler airflow dags trigger "${DAG_ID}" \
  --conf "{\"batch_id\":\"${BATCH_ID}\",\"simulate_failure\":true}"
echo "Open the Airflow UI and wait until failure_injection is marked failed."
read -r -p "Press Enter after you have inspected the failed run to start recovery... " _
echo "Triggering a normal recovery run with the same batch ID..."
docker compose exec airflow-scheduler airflow dags trigger "${DAG_ID}" \
  --conf "{\"batch_id\":\"${BATCH_ID}\",\"simulate_failure\":false}"
echo "The second run should complete; inspect the publish task and Spark SQL Gold tables."
