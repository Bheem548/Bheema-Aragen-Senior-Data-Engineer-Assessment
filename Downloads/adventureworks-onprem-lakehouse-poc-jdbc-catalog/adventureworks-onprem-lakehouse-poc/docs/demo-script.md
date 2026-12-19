# 5–7 minute demo script

Target duration: approximately 6 minutes. Only record after `make catalog-check` and a successful DAG run have completed on your machine.

| Time | Screen | Narration / demonstration |
|---|---|---|
| 0:00–0:40 | Architecture diagram | Explain HDFS storage, Iceberg table format, PostgreSQL-backed JDBC Catalog, Spark processing/SQL, Airflow orchestration and Superset analytics. |
| 0:40–1:20 | Source generator | Show AdventureWorks product CSV plus generated customers, orders and 120K+ order lines. Point out duplicates, nulls and CDC events. |
| 1:20–1:55 | HDFS NameNode UI / CLI | Show `/lakehouse/raw/<batch_id>` and `manifest.json`; explain checksum and immutable batch replay. |
| 1:55–2:30 | PostgreSQL | Show `iceberg_catalog` database and `iceberg_tables` registration; explain Spark uses JDBC directly, without Hive Metastore or REST catalog service. |
| 2:30–3:25 | Bronze/Silver/Gold Spark jobs | Explain raw retention, source-row idempotency, business-key dedupe, CDC merge, late-arriving events and schema evolution. |
| 3:25–4:10 | Airflow DAG | Walk through ingest → validate → bronze → silver → quality_check → failure_injection → gold → publish. |
| 4:10–4:55 | Failed and recovered run | Trigger intentional failure, inspect it after DQ, then rerun using the same batch ID with failure disabled. |
| 4:55–5:45 | Spark Thrift / Superset SQL Lab | Show Spark SQL querying `lake.gold.monthly_product_sales` through Spark Thrift Server. |
| 5:45–6:20 | Superset dashboard | Show monthly revenue and top products dashboard. |

## Recording checklist

- [ ] `docker compose ps` shows the required services healthy.
- [ ] `make catalog-check` prints both `JDBC_CATALOG_HDFS_SMOKE_PASSED` and `SPARK_THRIFT_QUERY_PASSED`.
- [ ] Airflow DAG completes with `simulate_failure=false`.
- [ ] One intentional failure and one successful recovery are visible.
- [ ] HDFS raw and warehouse directories are visible.
- [ ] `lake.gold.monthly_product_sales` returns data through Spark Thrift Server.
- [ ] Superset SQL Lab can query the Gold table and the dashboard loads.
- [ ] Do not display `.env` or credentials in the recording.
