#!/usr/bin/env bash
set -euo pipefail

JOB_NAME="${1:?job name required}"
shift
JOB_FILE="/opt/airflow/app/jobs/${JOB_NAME}.py"
if [[ ! -f "${JOB_FILE}" ]]; then
  echo "Spark job not found: ${JOB_FILE}" >&2
  exit 2
fi

: "${HDFS_USER:?HDFS_USER is required}"
: "${POSTGRES_USER:?POSTGRES_USER is required for Iceberg JDBC Catalog}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required for Iceberg JDBC Catalog}"

ICEBERG_VERSION="${ICEBERG_VERSION:-1.10.2}"
POSTGRES_JDBC_VERSION="${POSTGRES_JDBC_VERSION:-42.7.15}"
ICEBERG_JDBC_URI="${ICEBERG_JDBC_URI:-jdbc:postgresql://postgres:5432/iceberg_catalog}"
HDFS_URI="${HDFS_URI:-hdfs://namenode:8020}"
HDFS_WAREHOUSE_URI="${HDFS_WAREHOUSE_URI:-${HDFS_URI}/lakehouse/warehouse}"

exec "${SPARK_HOME}/bin/spark-submit" \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:${ICEBERG_VERSION},org.postgresql:postgresql:${POSTGRES_JDBC_VERSION}" \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=jdbc \
  --conf "spark.sql.catalog.lake.uri=${ICEBERG_JDBC_URI}" \
  --conf "spark.sql.catalog.lake.jdbc.user=${POSTGRES_USER}" \
  --conf "spark.sql.catalog.lake.jdbc.password=${POSTGRES_PASSWORD}" \
  --conf "spark.sql.catalog.lake.warehouse=${HDFS_WAREHOUSE_URI}" \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.hadoop.HadoopFileIO \
  --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 \
  --conf spark.blockManager.port=7079 \
  --conf spark.driver.memory=2g \
  --conf spark.executor.memory=768m \
  --conf spark.executor.cores=1 \
  --conf spark.executor.instances=2 \
  --conf "spark.hadoop.fs.defaultFS=${HDFS_URI}" \
  --conf spark.hadoop.dfs.client.use.datanode.hostname=true \
  --conf spark.hadoop.dfs.replication=1 \
  --conf spark.sql.shuffle.partitions="${SPARK_SQL_SHUFFLE_PARTITIONS:-8}" \
  --conf spark.sql.adaptive.enabled=true \
  --conf 'spark.redaction.regex=(?i)secret|password|token|access[.]key' \
  "${JOB_FILE}" "$@"
