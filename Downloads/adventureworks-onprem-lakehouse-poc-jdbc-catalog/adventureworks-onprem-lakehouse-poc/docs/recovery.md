# Recovery and rollback runbook

## 1. First triage

Inspect the failed Airflow task, then collect service logs:

```bash
docker compose ps
docker compose logs --tail=200 postgres postgres-db-init
docker compose logs --tail=200 namenode datanode hdfs-volume-init namenode-format hdfs-init
docker compose logs --tail=200 spark-master spark-worker spark-thrift
docker compose logs --tail=200 airflow-scheduler airflow-webserver
```

Classify the failure as source download, WebHDFS/HDFS, raw validation, Spark startup, Iceberg JDBC Catalog, Spark SQL endpoint, data quality or publish.

## 2. HDFS permission/format errors

The project uses fresh volumes under Compose project name `adventureworks-onprem-lakehouse-jdbc`. The `hdfs-volume-init` service prepares volume mount points before NameNode/DataNode start. The `namenode-format` task formats only a truly empty NameNode directory and refuses to format a non-empty unformatted volume.

Check:

```bash
docker compose logs hdfs-volume-init namenode-format namenode datanode
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode ls -ldn /data/dfs/name
docker compose exec datanode ls -ldn /data/dfs/data
```

Do not manually delete `current/VERSION` or run `hdfs namenode -format` against an existing volume. Back up and inspect any non-empty unformatted directory first.

## 3. PostgreSQL / JDBC Catalog errors

Check the catalog database and credentials:

```bash
docker compose exec postgres pg_isready -U "$POSTGRES_USER" -d iceberg_catalog
docker compose logs --tail=200 postgres postgres-db-init spark-thrift
```

Check whether Iceberg initialized its catalog tables:

```bash
docker compose exec postgres psql -U "$POSTGRES_USER" -d iceberg_catalog -c '\dt'
```

The JDBC catalog is created by the first Spark job that opens `lake`. Its metadata tables (for example `iceberg_tables` and namespace properties) are created in the `iceberg_catalog` database. If PostgreSQL is reachable but catalog access fails, capture the Spark driver exception; do not manually create or modify Iceberg's internal catalog tables.

## 4. Mandatory integration smoke test

Before the full DAG:

```bash
make catalog-check
```

This must validate PostgreSQL reachability, Spark write/read to Iceberg on HDFS, catalog registration in PostgreSQL and query through Spark Thrift Server. If any stage fails, keep the output and logs; do not trigger the main DAG until fixed.

## 5. Replay rules

- Reuse the same batch ID when retrying the same logical source delivery.
- Use a new batch ID for a new source delivery.
- A committed `manifest.json` means the raw HDFS batch is immutable and ingestion reuses it on retry.
- Bronze merges on `(source_batch_id, source_file, source_row_id)`.
- Silver merges on business key and compares `source_updated_at` for CDC ordering.
- Gold is rebuilt from the curated Silver layer after quality checks.

Intentional failure/recovery demo:

```bash
./scripts/demo_failure_recovery.sh
```

## 6. Inspect and roll back Iceberg snapshots

Query snapshots via Superset SQL Lab or Spark Thrift:

```sql
SELECT committed_at, snapshot_id, parent_id, operation
FROM lake.silver.sales_order_lines.snapshots
ORDER BY committed_at DESC;
```

Use an actual snapshot ID from your output:

```sql
CALL lake.system.rollback_to_snapshot(
  'silver.sales_order_lines',
  1234567890123456789
);
```

Never remove Iceberg metadata JSON, manifest lists or Parquet files manually from HDFS.

## 7. Backup consistency

Back up PostgreSQL's `iceberg_catalog` database and the HDFS warehouse from the same recovery point:

```bash
mkdir -p backups
docker compose exec -T postgres \
  sh -c 'pg_dump -U "$POSTGRES_USER" iceberg_catalog' \
  > backups/iceberg_catalog.sql
docker compose exec namenode hdfs dfs -get /lakehouse/warehouse backups/warehouse
```

Back up `/lakehouse/raw` separately if raw replay/audit data must be retained. Never commit backups or secrets. Restore the PostgreSQL catalog and matching HDFS warehouse together; then run `make catalog-check` before resuming Airflow.

## 8. Fresh deployment / destructive reset

This edition uses a distinct Compose project name and named volumes. To stop without deleting persistent data:

```bash
docker compose down
```

To permanently delete this edition's PostgreSQL/HDFS/Superset volumes (destructive):

```bash
docker compose down -v
```

Only run the destructive command when you intend to discard all stored data. It is not a troubleshooting shortcut for a volume whose NameNode format is uncertain.

## 9. Security

The local POC uses HDFS simple authentication, one HDFS identity, PostgreSQL credentials in a local `.env`, and an unauthenticated Spark Thrift endpoint bound to localhost. This is not a production security baseline. For production, add Kerberos, TLS, secret manager integration, HDFS ACLs, SQL authorization, network isolation and monitored backup/restore procedures.
