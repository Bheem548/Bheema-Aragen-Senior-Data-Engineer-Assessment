#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"
if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

: "${POSTGRES_USER:?Run ./scripts/init_env.sh and configure .env first}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"

printf '\n[1/4] Checking PostgreSQL catalog database...\n'
docker compose exec -T postgres pg_isready -U "${POSTGRES_USER}" -d iceberg_catalog

printf '\n[2/4] Creating, writing and reading an Iceberg table through JDBC Catalog + HDFS...\n'
docker compose exec -T airflow-scheduler \
  /opt/airflow/app/scripts/spark_submit.sh jdbc_catalog_smoke_test --batch-id catalog_smoke

printf '\n[3/4] Verifying catalog registration in PostgreSQL...\n'
table_count="$(docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER}" -d iceberg_catalog -Atc \
  "SELECT COUNT(*) FROM iceberg_tables WHERE table_namespace = 'validation' AND table_name = 'catalog_smoke_test';" | tr -d '\r')"
if [[ ! "${table_count}" =~ ^[0-9]+$ ]] || (( table_count < 1 )); then
  echo "Expected JDBC catalog row not found in public.iceberg_tables (count=${table_count:-empty})." >&2
  exit 1
fi
printf 'PostgreSQL catalog entry found: %s row(s).\n' "${table_count}"

printf '\n[4/4] Querying the same Iceberg table through Spark Thrift Server...\n'
docker compose exec -T airflow-scheduler python - <<'PY'
import os
from pyhive import hive

conn = hive.Connection(
    host=os.environ.get("SQL_ENDPOINT_HOST", "spark-thrift"),
    port=int(os.environ.get("SQL_ENDPOINT_PORT", "10000")),
    username=os.environ.get("SQL_ENDPOINT_USER", "spark"),
    database="default",
    auth=os.environ.get("SQL_ENDPOINT_AUTH", "NOSASL"),
    timeout=60,
)
try:
    cursor = conn.cursor()
    cursor.execute(
        "SELECT COUNT(*), MAX(check_name) FROM lake.validation.catalog_smoke_test"
    )
    row = cursor.fetchone()
    assert row == (1, "jdbc_catalog_hdfs_roundtrip"), row
    print(f"SPARK_THRIFT_QUERY_PASSED rows={row[0]} check={row[1]}")
    cursor.close()
finally:
    conn.close()
PY

printf '\nJDBC Catalog + PostgreSQL + HDFS + Spark SQL integration smoke test PASSED.\n'
