#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ROOT_DIR}/.env"
mkdir -p "${ROOT_DIR}/data" "${ROOT_DIR}/logs"
# The Airflow containers run as UID 50000:0. A bind-mounted directory owned
# by the host user may not be writable by that UID on Linux/WSL, so keep these
# two local-POC scratch mounts writable. Do not reuse this permission model in
# a production deployment; use dedicated ownership/ACLs instead.
chmod 0777 "${ROOT_DIR}/data" "${ROOT_DIR}/logs" 2>/dev/null || true

if [[ -f "${ENV_FILE}" ]]; then
  echo ".env already exists; leaving it unchanged. Review it before starting the stack."
  exit 0
fi

rand_hex() {
  python3 -c 'import secrets; print(secrets.token_hex(32))'
}
fernet_key() {
  python3 -c 'import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())'
}

cat > "${ENV_FILE}" <<EOF_ENV
# Local development secrets. Never commit this file.
POSTGRES_USER=lakehouse
POSTGRES_PASSWORD=$(rand_hex)
HDFS_USER=hadoop
ICEBERG_VERSION=1.10.2
ICEBERG_JDBC_URI=jdbc:postgresql://postgres:5432/iceberg_catalog
POSTGRES_JDBC_VERSION=42.7.15
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=$(rand_hex)
AIRFLOW_FERNET_KEY=$(fernet_key)
AIRFLOW_SECRET_KEY=$(rand_hex)
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_EMAIL=admin@example.local
SUPERSET_ADMIN_PASSWORD=$(rand_hex)
SUPERSET_SECRET_KEY=$(rand_hex)
DQ_FRESHNESS_HOURS=24
POSTGRES_HOST_PORT=5433
HDFS_RPC_HOST_PORT=8020
HDFS_WEB_HOST_PORT=9870
HDFS_DATANODE_WEB_HOST_PORT=9864
SPARK_MASTER_HOST_PORT=7077
SPARK_UI_HOST_PORT=8081
SPARK_THRIFT_HOST_PORT=10000
AIRFLOW_HOST_PORT=8080
SUPERSET_HOST_PORT=8088
SPARK_SQL_SHUFFLE_PARTITIONS=8
SPARK_WORKER_MEMORY=4G
SPARK_WORKER_CORES=4
EOF_ENV

chmod 600 "${ENV_FILE}"
echo "Created ${ENV_FILE} with random local development secrets. Keep it out of Git."
