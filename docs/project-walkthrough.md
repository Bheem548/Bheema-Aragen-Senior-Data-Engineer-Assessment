# Detailed Project Walkthrough — HDFS + Spark + Iceberg JDBC Catalog

> **Important validation note:** Static checks and local Python unit tests can run without Docker. This environment has no Docker Engine, so no claim is made that HDFS, PostgreSQL, Spark, Iceberg JDBC Catalog, Spark Thrift Server, Airflow and Superset have been brought up together. On the target machine, run `docker compose config`, then `docker compose up -d`, then `make catalog-check`. Do not start the full DAG until the integration smoke test succeeds.

## 1. What this POC demonstrates

This project demonstrates an on-premise data lakehouse pipeline using public AdventureWorks product data plus synthetic related entities. It covers ingestion, raw retention, Bronze/Silver/Gold Iceberg tables, batch replay, CDC updates/deletes, duplicate handling, late-arriving records, schema evolution, automated data-quality rules, orchestration, SQL analytics and operational recovery.

## 2. Architecture and component responsibilities

- **HDFS** stores source files, Parquet data files and Iceberg table metadata files.
- **Apache Iceberg** adds table semantics above files: atomic commits, snapshots, schema evolution, hidden partitioning and metadata tables.
- **Iceberg JDBC Catalog** tracks database/table namespaces, table names and current Iceberg metadata locations in PostgreSQL.
- **PostgreSQL** hosts three databases: `iceberg_catalog`, `airflow` and `superset`.
- **Apache Spark** reads raw files from HDFS, performs data transformations and commits Iceberg table updates.
- **Spark Thrift Server** exposes Spark SQL via a JDBC endpoint implementing the HiveServer2 protocol. It is not HiveServer2 from Apache Hive and does not use Hive Metastore.
- **Apache Airflow** sequences ingestion, validation, Spark jobs, data quality, failure injection and publishing.
- **Apache Superset** connects to Spark Thrift Server through PyHive and visualizes Gold tables.

## 3. Why the project uses Iceberg JDBC Catalog

The previous HiveCatalog approach caused Spark's Iceberg client to call Hive Metastore through Thrift. The reported `Invalid method name: get_table` error was related to the Hive Metastore API mismatch. The final project removes Hive Metastore entirely.

Iceberg's JDBC Catalog uses a relational database to manage table registrations. Spark's `SparkCatalog` is configured with `type=jdbc`, a PostgreSQL JDBC URL and `jdbc.user`/`jdbc.password` properties. PostgreSQL supports the atomic transactions needed by JDBC Catalog commits. There is no separate REST service and no Hive Metastore Thrift dependency. See [Iceberg JDBC Catalog docs](https://iceberg.apache.org/docs/1.10.2/jdbc/).

### Spark configuration

```properties
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type=jdbc
spark.sql.catalog.lake.uri=jdbc:postgresql://postgres:5432/iceberg_catalog
spark.sql.catalog.lake.jdbc.user=<POSTGRES_USER>
spark.sql.catalog.lake.jdbc.password=<POSTGRES_PASSWORD>
spark.sql.catalog.lake.warehouse=hdfs://namenode:8020/lakehouse/warehouse
spark.sql.catalog.lake.io-impl=org.apache.iceberg.hadoop.HadoopFileIO
```

The PostgreSQL JDBC driver and matching Iceberg Spark runtime jar are loaded through Spark `--packages`. The Iceberg runtime coordinate is specific to Spark 3.5 and Scala 2.12.

## 4. Startup sequence and dependency order

Docker Compose starts the following dependency chain:

1. The environment setup script creates `.env` with `0600` permissions and makes the local data/log bind mounts writable to the Airflow container UID (local-POC only).
2. PostgreSQL starts and reports healthy.
3. `postgres-db-init` creates any missing `iceberg_catalog` and `superset` databases. This also supports an existing PostgreSQL volume where the init scripts do not run again.
4. `hdfs-volume-init` runs as root to prepare and grant write permissions to the named-volume mount directories.
5. `namenode-format` formats only an empty NameNode volume. If it finds a non-empty unformatted volume, it exits rather than destroy potential data.
6. NameNode and DataNode start; HDFS initialization waits until one DataNode registers.
7. `hdfs-init` creates `/lakehouse/raw`, `/lakehouse/warehouse`, `/lakehouse/published` and `/tmp`.
8. Spark Master and Worker start.
9. Spark Thrift Server downloads Iceberg 1.10.2 Spark 3.5 runtime and PostgreSQL JDBC driver, then starts Spark SQL with the JDBC Catalog settings.
10. Airflow initializes its database and admin user; scheduler and webserver start.
11. Superset initializes and starts after the SQL endpoint is healthy.

The Compose project is named `adventureworks-onprem-lakehouse-jdbc`, which isolates this version's named volumes from previous editions.

## 5. Input data and data generator

The product source is [AdventureWorks_Products.csv](https://github.com/mustafaabdelaziz/Adventureworks_Data_Exploration/blob/main/AdventureWorks_Products.csv). The generator creates customers, sales-order headers and 120K+ sales-order lines, plus a change feed. The feed contains inserts, updates, deletes and duplicates; source rows intentionally include nulls and invalid ranges. The delta adds `sales_channel` to demonstrate schema evolution.

The entities and keys are:

| Entity | Key | Relationship |
|---|---|---|
| Product | `product_id` | Referenced by order lines |
| Customer | `customer_id` | Referenced by order headers |
| Sales order | `sales_order_id` | One customer, many lines |
| Sales order line | `(sales_order_id, line_number)` | References order and product |

## 6. Ingestion to HDFS raw

`src/lakehouse/ingestion.py` performs the following steps:

1. Creates a WebHDFS client against NameNode port 9870 using `HDFS_USER`.
2. Downloads the Product CSV to the Airflow data volume only if it is not already cached.
3. Generates the related datasets for the requested batch ID.
4. Uploads all CSV files to `/lakehouse/raw/<batch_id>/`.
5. Calculates SHA-256 and byte size for each file.
6. Writes `manifest.json.tmp` and renames it to `manifest.json` only after every CSV upload completes.
7. On retry, a batch with a committed manifest is reused unchanged.

This immutable-manifest pattern makes Airflow task retries deterministic. The manifest is written last, so its presence marks the batch as complete.

## 7. Bronze layer

`jobs/bronze.py` reads raw CSVs from HDFS and creates Iceberg tables under `lake.bronze`.

Bronze preserves raw defects rather than silently cleaning them. It adds `source_batch_id`, `source_file`, `source_row_id` and `ingested_at`. MERGE uses `(source_batch_id, source_file, source_row_id)` to make a batch replay idempotent while retaining distinct duplicate source deliveries.

Partitioning is selected by workload: products/customers use bucket transforms; sales orders and sales order lines use date transforms. Table format version 2 is requested for the tables that need row-level operations.

## 8. Silver layer and CDC

`jobs/silver.py` builds conformed dimensions and facts.

- Dimension rows are deduplicated by business key.
- Latest events are chosen using `source_updated_at`, then deterministic source/batch tie-breakers.
- The event timestamp, not `order_date`, controls CDC ordering. A record may arrive late for an old business date but still be the newest source update.
- Upsert events are checked for mandatory keys, valid quantities/prices/discounts, and product/order references.
- A `MERGE INTO` applies valid newer updates, inserts new rows and processes delete events.
- `sales_channel` is added with Iceberg `ALTER TABLE ADD COLUMNS` when absent.

The sales-order-line business key is `(sales_order_id, line_number)`.

## 9. Data-quality checks

`jobs/quality_check.py` executes the rule set and writes audit output into `lake.audit.dq_results`. The checks cover uniqueness, mandatory values, numeric ranges, referential integrity, freshness and reconciliation between latest deduplicated Bronze events and valid Silver rows. A failed quality gate fails the Airflow run before Gold publishing.

## 10. Gold layer

`jobs/gold.py` creates business-ready aggregates in `lake.gold`, including:

- `monthly_product_sales` — monthly revenue/quantity by product.
- `monthly_region_sales` — monthly revenue/order/quantity by region.

Gold is derived from Silver and is designed for BI consumption. Example SQL is in `sql/analytics.sql`.

## 11. Spark Thrift Server and Superset

Spark Thrift Server starts the Spark class `org.apache.spark.sql.hive.thriftserver.HiveThriftServer2`. This service exposes a HiveServer2-compatible JDBC protocol, but the execution engine is Spark SQL. It is not an Apache Hive deployment, does not require Hive Metastore, and does not reproduce the previous Hive Metastore `get_table` call.

Superset uses PyHive with:

```text
hive://spark@spark-thrift:10000/default?auth=NOSASL
```

From Superset SQL Lab, query `lake.gold.monthly_product_sales` or `lake.gold.monthly_region_sales`, then create datasets/charts/dashboards.

## 12. Airflow DAG and retry behavior

The DAG `adventureworks_onprem_lakehouse` executes:

`ingest → validate → bronze → silver → quality_check → failure_injection → gold → publish`

Default tasks use retries and retry delays. The failure-injection task can raise a deliberate exception after quality checks when `simulate_failure=true`. `scripts/demo_failure_recovery.sh` creates one failed run, waits for inspection and triggers a recovered run with the same batch ID. Because raw batches are immutable and Silver uses business-key merges, replay should not append duplicate final rows.

## 13. First integration test: `make catalog-check`

Run this before the DAG. The smoke test creates `lake.validation.catalog_smoke_test`, inserts a row, reads the row back, checks that the Iceberg table location starts with `hdfs://namenode:8020/`, checks the catalog registration in PostgreSQL, then queries the same table from Spark Thrift Server.

Only if the markers `JDBC_CATALOG_HDFS_SMOKE_PASSED` and `SPARK_THRIFT_QUERY_PASSED` appear should you proceed to the full Airflow DAG. This checks the critical cross-component path: Spark → PostgreSQL JDBC Catalog + HDFS → Spark SQL endpoint.

## 14. Recovery and troubleshooting

Start with:

```bash
docker compose ps
docker compose logs --tail=200 postgres namenode datanode hdfs-init
docker compose logs --tail=200 spark-master spark-worker spark-thrift
docker compose logs --tail=200 airflow-scheduler
```

If `make catalog-check` fails, do not proceed to the DAG. See [`recovery.md`](recovery.md) for fault-specific guidance and safe reset rules. Do not delete HDFS or PostgreSQL volumes unless you intend to discard data.

## 15. Security and production limitations

This stack uses simple HDFS authentication, a single HDFS identity and a no-auth local Spark Thrift endpoint. Ports are bound to localhost. It is a single-node POC with replication factor 1, not a production design. Production would require Kerberos, TLS, HDFS ACLs, query authorization, multiple DataNodes/NameNode HA, secret management, network policy and backup/monitoring automation.
