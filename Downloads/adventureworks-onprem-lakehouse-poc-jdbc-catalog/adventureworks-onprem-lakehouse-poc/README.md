# AdventureWorks On-Prem Apache Lakehouse POC

A Docker Compose demonstration of an on-premise lakehouse using **Apache Hadoop HDFS, Apache Spark, Apache Iceberg JDBC Catalog, Apache Airflow and Apache Superset**. PostgreSQL is used only as the JDBC catalog database and as the metadata database for Airflow/Superset. No managed cloud data services, MinIO, Hive Metastore, Trino or separate REST catalog service are used.

> **Honest validation status:** The source code and configuration checks are run by the included CI/tests. This authoring environment does not have Docker Engine, so the containers and full integration cannot be executed here. This package includes a real integration smoke-test (`make catalog-check`) that must pass on the Docker host before you run the main Airflow DAG. A passing unit test or YAML parse is not evidence that the cluster is running.

## 1. Final architecture

```mermaid
flowchart TD
  A[AdventureWorks Products CSV + generated related datasets] --> B[Python ingestion]
  B --> C[HDFS raw landing /lakehouse/raw]
  C --> D[Airflow DAG]
  D --> E[PySpark jobs]
  E --> F[Iceberg tables: Bronze / Silver / Gold]
  F --> G[HDFS warehouse /lakehouse/warehouse]
  E <-->|JDBC| H[(PostgreSQL Iceberg JDBC Catalog)]
  I[Superset] -->|PyHive / HS2 protocol| J[Spark Thrift Server]
  J --> E
  J --> F
```

The diagram separates **catalog metadata** from **table storage**:

- HDFS stores source files, Parquet data files, Iceberg metadata JSON, manifests and snapshots.
- Iceberg defines table format, schema/partition evolution, snapshots and atomic table commits.
- Iceberg `JdbcCatalog` stores table identifiers and metadata pointers in PostgreSQL. Spark connects directly to PostgreSQL using the PostgreSQL JDBC driver. There is no Hive Metastore Thrift call and no REST catalog server.
- Spark performs all Bronze/Silver/Gold writes and serves analytical SQL through Spark Thrift Server.
- Airflow orchestrates ingestion, validation, Spark jobs, quality gates and publishing.
- Superset connects to Spark Thrift Server using the HiveServer2-compatible protocol. This is **not an Apache Hive deployment** and does not use Hive Metastore.

## 2. Pinned component versions

| Component | Version / image | Notes |
|---|---|---|
| Hadoop HDFS | `ghcr.io/apache/hadoop:3.3.6` | NameNode + DataNode; one DataNode for local POC |
| Spark | `apache/spark:3.5.6-java17-scala` | Spark 3.5.6, Scala 2.12, Java 17 |
| PySpark client | `pyspark==3.5.6` | Installed in the Airflow image for spark-submit |
| Iceberg runtime | `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.2` | Runtime is specific to Spark 3.5 / Scala 2.12 |
| JDBC driver | `org.postgresql:postgresql:42.7.15` | Resolved by Spark's `--packages` |
| PostgreSQL | `postgres:16.6` | Stores Iceberg catalog, Airflow and Superset metadata databases |
| Airflow | `apache/airflow:2.10.5-python3.11` | LocalExecutor |
| Superset | `apache/superset:4.1.1` | Uses PyHive to connect to Spark Thrift Server |

Iceberg's JDBC catalog uses a relational database to track Iceberg tables. The database must support atomic transactions; the catalog connection is configured through `uri` plus `jdbc.*` properties. The official Spark configuration example uses `SparkCatalog`, `type=jdbc`, `uri`, `jdbc.user` and `jdbc.password`. See [Iceberg JDBC Catalog documentation](https://iceberg.apache.org/docs/1.10.2/jdbc/). The matching Spark runtime artifact is `iceberg-spark-runtime-3.5_2.12`; Spark 3.5 remains a maintained Iceberg integration line ([Iceberg multi-engine support](https://iceberg.apache.org/multi-engine-support/)).

## 3. Data used

The real product input is [AdventureWorks_Products.csv](https://github.com/mustafaabdelaziz/Adventureworks_Data_Exploration/blob/main/AdventureWorks_Products.csv). The generator creates related entities so the POC can show fact/dimension joins and change processing.

| Dataset | Approximate baseline |
|---|---:|
| Products | Public CSV source |
| Customers | 2,500 |
| Sales order headers | 20,000 |
| Sales order lines | 120,120 |
| Sales order-line delta | 1,850 events |

The incremental feed includes updates, late-arriving inserts, deletes and duplicate deliveries. The fixture also introduces duplicate keys, null/missing values and invalid ranges. The delta adds `sales_channel` to demonstrate schema evolution. See [`docs/data-contract.md`](docs/data-contract.md).

## 4. Services and host ports

| Service | Host endpoint | Role |
|---|---|---|
| Airflow | http://localhost:8080 | DAG orchestration |
| HDFS NameNode UI | http://localhost:9870 | HDFS namespace/status |
| Spark Master UI | http://localhost:8081 | Spark standalone cluster |
| Spark Thrift Server | `localhost:10000` | Spark SQL JDBC endpoint |
| Superset | http://localhost:8088 | SQL Lab and dashboards |
| PostgreSQL | `localhost:5433` | Host-mapped catalog/application DB |

The DataNode UI is mapped to `localhost:9864`. The PostgreSQL service itself is internal to the Compose network except for the localhost-only port mapping. Usernames/passwords are generated into `.env` by `scripts/init_env.sh`.

## 5. Prerequisites

- Docker Desktop with WSL2 enabled (Windows) or Docker Engine + Docker Compose v2 (Linux).
- WSL2 Ubuntu is recommended on Windows. Keep the source project in the WSL Linux filesystem, not under `/mnt/c`, to reduce bind-mount and file-permission surprises.
- At least 12 GB RAM available to Docker; 16 GB is preferable. Default Spark worker allocation is 4 GB / 4 cores.
- At least 15–20 GB free disk space for images and named volumes.
- Internet access on first startup to pull images and resolve Maven packages (Iceberg runtime and PostgreSQL JDBC driver).

## 6. Start from a clean project directory

Extract the ZIP, open Ubuntu/WSL or Linux terminal, and change to the directory containing `docker-compose.yml`:

```bash
cd adventureworks-onprem-lakehouse-poc
```

Create local secrets and directories:

```bash
./scripts/init_env.sh
```

This creates `.env` with random passwords/keys (`0600`) and prepares local `data/` and `logs/` bind mounts to be writable by the Airflow container UID. The world-writable data/log directories are a local-POC convenience, not a production permission model. Do not commit `.env`. The Compose project name is `adventureworks-onprem-lakehouse-jdbc`, which creates a fresh set of named volumes separate from earlier versions of this POC. Review `.env` before starting, particularly memory/port values.

Validate the Compose model, build custom images and start services:

```bash
docker compose config
docker compose build
docker compose up -d
docker compose ps
```

The first build/pull may take a while. Do not proceed to the data DAG just because `docker compose up -d` returned; inspect the health status and logs.

## 7. HDFS startup and storage layout

The Compose file deliberately has two HDFS initialization steps:

1. `hdfs-volume-init` runs as root and creates/chmods the named-volume mount directories before the Hadoop processes start. This avoids the NameNode/DataNode startup failure caused by an unwriteable bind/volume directory.
2. `namenode-format` formats the NameNode only if the NameNode directory is truly empty. If the volume has files but no `current/VERSION`, it stops and asks for manual inspection. It never automatically reformats a non-empty directory.

Hadoop containers run as the `hadoop` OS user in this image; `.env` defaults `HDFS_USER=hadoop` so WebHDFS and Spark clients use the same simple-auth identity. This is a local POC configuration, not a Kerberos security model.

After startup:

```bash
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -ls -R /lakehouse
```

Expected directories include `/lakehouse/raw`, `/lakehouse/warehouse`, `/lakehouse/published` and `/tmp`. If the NameNode or DataNode is unhealthy, stop and inspect its logs before running the catalog check.

## 8. Validate the Iceberg JDBC Catalog before Airflow

This is the first integration test to run. Do not trigger the full DAG until it passes:

```bash
make catalog-check
```

The script performs an end-to-end round trip:

1. Checks that PostgreSQL's `iceberg_catalog` database accepts connections.
2. Runs `jobs/jdbc_catalog_smoke_test.py` through the same `spark-submit` wrapper used by DAG jobs.
3. Spark connects to PostgreSQL with Iceberg `JdbcCatalog`, creates `lake.validation.catalog_smoke_test`, writes one row, reads it back, and verifies that the table location is on HDFS.
4. The script checks that the table registration exists in PostgreSQL's `iceberg_tables` catalog table.
5. It connects through PyHive to Spark Thrift Server and queries the same Iceberg table.

Expected markers:

```text
JDBC_CATALOG_HDFS_SMOKE_PASSED
SPARK_THRIFT_QUERY_PASSED
JDBC Catalog + PostgreSQL + HDFS + Spark SQL integration smoke test PASSED.
```

If this check fails, do not run the DAG yet. Capture the exact error and relevant logs; see [`docs/recovery.md`](docs/recovery.md).

## 9. Run the Airflow pipeline

Open http://localhost:8080 and use the Airflow credentials in `.env`. Enable/trigger:

`adventureworks_onprem_lakehouse`

Example run configuration:

```json
{
  "batch_id": "demo_batch",
  "simulate_failure": false
}
```

DAG order:

```text
ingest → validate → bronze → silver → quality_check
       → failure_injection → gold → publish
```

The first run downloads the AdventureWorks CSV if not already present in the Airflow data volume, generates customers/orders/order-lines and delta fixtures, and lands immutable source files in HDFS. Spark then creates and populates Iceberg Bronze/Silver/Gold tables.

## 10. Data layers and important code files

| Area | Code |
|---|---|
| Source generation | `src/lakehouse/data_generator.py` |
| WebHDFS ingestion and immutable batch manifest | `src/lakehouse/ingestion.py` |
| Shared Spark JDBC Catalog configuration | `jobs/spark_common.py` |
| Bronze source retention | `jobs/bronze.py` |
| Silver dedupe, conforming and CDC MERGE | `jobs/silver.py` |
| Automated DQ checks | `jobs/quality_check.py` |
| Gold aggregates | `jobs/gold.py` |
| Publish completion manifest | `src/lakehouse/publish.py` |
| Airflow DAG | `dags/adventureworks_onprem_lakehouse.py` |
| Catalog/storage/SQL smoke test | `jobs/jdbc_catalog_smoke_test.py` |
| Spark submit launcher | `scripts/spark_submit.sh` |
| Analytical SQL examples | `sql/analytics.sql` |

## 11. Catalog and SQL connection details

The Spark catalog is named `lake` and is configured as:

```properties
spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type=jdbc
spark.sql.catalog.lake.uri=jdbc:postgresql://postgres:5432/iceberg_catalog
spark.sql.catalog.lake.jdbc.user=<POSTGRES_USER>
spark.sql.catalog.lake.jdbc.password=<POSTGRES_PASSWORD>
spark.sql.catalog.lake.warehouse=hdfs://namenode:8020/lakehouse/warehouse
spark.sql.catalog.lake.io-impl=org.apache.iceberg.hadoop.HadoopFileIO
```

The PostgreSQL catalog database contains Iceberg table/namespace metadata and metadata-file pointers; it does not contain Parquet data. HDFS contains the physical table files and Iceberg metadata JSON/manifests/snapshots.

Superset connection URI:

```text
hive://spark@spark-thrift:10000/default?auth=NOSASL
```

The URI scheme/transport is HiveServer2-compatible because the Python SQLAlchemy driver is PyHive. The server is **Spark Thrift Server**, and SQL executes in Spark. This is not Apache Hive and there is no Hive Metastore in this stack.

Example tables to query in Superset SQL Lab:

- `lake.gold.monthly_product_sales`
- `lake.gold.monthly_region_sales`
- `lake.silver.sales_order_lines`
- `lake.audit.dq_results`

Use `sql/analytics.sql` for example queries.

## 12. Failure/recovery demonstration

Run:

```bash
./scripts/demo_failure_recovery.sh
```

It triggers a run with `simulate_failure=true`, pauses so you can inspect the deliberate Airflow failure after quality checks, then triggers a successful run with the same batch ID and failure disabled. Ingestion reuses the HDFS batch with a committed manifest. Bronze uses source-row identity; Silver uses business keys and source update timestamps.

## 13. Useful operational commands

```bash
# Container status and logs
docker compose ps
docker compose logs -f --tail=200 namenode datanode hdfs-init
docker compose logs -f --tail=200 postgres spark-thrift
docker compose logs -f --tail=200 airflow-scheduler superset

# HDFS files
docker compose exec namenode hdfs dfs -ls -R /lakehouse

# Catalog / storage / SQL integration smoke test
make catalog-check

# Python unit tests, lint and static checks
make test
make lint
python -m compileall -q dags src jobs tests
python - <<'PY'
import yaml
from pathlib import Path
yaml.safe_load(Path('docker-compose.yml').read_text())
print('Compose YAML parsed')
PY

# Stop without deleting persistent data
docker compose down
```

Do not use `docker compose down -v` unless you intentionally want to delete this edition's PostgreSQL/HDFS/Superset data volumes. Back up first.

## 14. PostgreSQL databases and backups

PostgreSQL has three databases:

- `airflow`: Airflow operational metadata.
- `iceberg_catalog`: Iceberg JDBC catalog metadata.
- `superset`: Superset application metadata.

The Iceberg catalog stores the identifiers and metadata pointers. The actual Iceberg files stay in HDFS `/lakehouse/warehouse`; raw source and batch manifests are under `/lakehouse/raw` and publish manifests under `/lakehouse/published`. Back up the `iceberg_catalog` database and the HDFS warehouse from the same recovery point. See [`docs/recovery.md`](docs/recovery.md).

## 15. Known limitations and hardening

This is a single-host POC: one NameNode, one DataNode, replication factor 1, HDFS simple authentication, a PostgreSQL JDBC catalog and Spark Thrift Server without TLS/authentication. It is not a high-availability production platform. For production, add NameNode HA, multiple DataNodes, Kerberos, TLS, secure secret management, least-privilege HDFS ACLs, network isolation, query authorization, backup automation and metrics/alerting.

The project-authoring environment did not have Docker Engine. As a result, image pulls/builds, live HDFS initialization, PostgreSQL/JDBC catalog initialization, Spark read/write, Spark Thrift query, Airflow execution and Superset connectivity are **not claimed as passing** until `make catalog-check` and the complete DAG are run successfully on the target Docker host.

## 16. Documentation

- [`docs/architecture.mmd`](docs/architecture.mmd) — architecture diagram.
- [`docs/project-walkthrough.md`](docs/project-walkthrough.md) — detailed end-to-end technical walkthrough.
- [`docs/data-contract.md`](docs/data-contract.md) — source entities, business keys and CDC rules.
- [`docs/demo-script.md`](docs/demo-script.md) — 5–7 minute interview demo.
- [`docs/recovery.md`](docs/recovery.md) — triage, replay, backup and rollback runbook.
- [`docs/validation.md`](docs/validation.md) — actual tests run and tests still requiring Docker.
