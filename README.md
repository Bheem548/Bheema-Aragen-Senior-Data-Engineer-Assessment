# AdventureWorks On-Prem Lakehouse POC

A local, Docker-based data lakehouse built with Apache technologies. It loads AdventureWorks data into HDFS, processes it with Spark and Iceberg, orchestrates the pipeline with Airflow, and exposes SQL analytics through Spark Thrift Server and Superset.

> **This is a proof of concept, not a production HA platform.** Start the services and pass the catalog smoke test before triggering the Airflow pipeline. Unit tests and configuration checks alone do not prove that the containers work together.

## Architecture

```mermaid
flowchart TB
    SRC[AdventureWorks Products CSV\n+ generated customers, orders and order lines]
    ING[Python ingestion]
    RAW[(Apache HDFS\nRaw files /lakehouse/raw)]
    AF[Apache Airflow\nOrchestration]
    SPARK[Apache Spark / PySpark\nBronze → Silver → Gold]
    ICE[Apache Iceberg\nTable format, snapshots, schema evolution]
    WH[(Apache HDFS\nIceberg warehouse)]
    PG[(PostgreSQL\nIceberg JDBC Catalog)]
    THRIFT[Spark Thrift Server\nSQL endpoint]
    BI[Apache Superset\nSQL Lab and dashboards]

    SRC --> ING --> RAW
    RAW --> AF --> SPARK
    SPARK --> ICE
    ICE --> WH
    SPARK <-->|JDBC catalog metadata| PG
    WH --> THRIFT
    THRIFT --> BI
```

**What each component does**

- **HDFS** stores raw files and Iceberg table data/metadata files.
- **Iceberg** provides table metadata, snapshots, partitioning and schema evolution.
- **PostgreSQL** stores the Iceberg JDBC Catalog records. It does not store the Parquet data.
- **Spark** performs Bronze, Silver and Gold transformations and serves SQL queries.
- **Airflow** runs the pipeline in the required order and handles retries/dependencies.
- **Spark Thrift Server** exposes Spark SQL using the HiveServer2-compatible protocol. This project does **not** run Apache Hive or Hive Metastore.
- **Superset** connects to Spark Thrift Server for SQL and dashboards.

## Technology versions

| Component | Version |
|---|---|
| Hadoop HDFS | 3.3.6 |
| Apache Spark | 3.5.6 (Java 17, Scala 2.12) |
| Apache Iceberg Spark runtime | 1.10.2 |
| PostgreSQL | 16.6 |
| Apache Airflow | 2.10.5 |
| Apache Superset | 4.1.1 |

The Iceberg Spark runtime must match Spark 3.5 and Scala 2.12. Keep the versions in `.env` and the Docker configuration aligned when changing dependencies.

## Data included

The public AdventureWorks Products CSV is used as the product source. The project generates related datasets for the demo:

| Dataset | Approximate baseline rows |
|---|---:|
| Products | From public CSV |
| Customers | 2,500 |
| Sales order headers | 20,000 |
| Sales order lines | 120,120 |
| Incremental order-line events | 1,850 |

The generated data includes duplicate deliveries, missing values, invalid values, updates, deletes and late-arriving records. It also adds a column in the incremental feed to demonstrate schema evolution.

## Prerequisites

- Docker Desktop with WSL2 enabled, or Docker Engine and Docker Compose v2.
- On Windows, use Ubuntu/WSL2 and keep the project inside the WSL Linux filesystem (for example `~/projects`), not under `/mnt/c`.
- Recommended: 16 GB RAM available to Docker and at least 20 GB free disk space.
- Internet access for the initial image pulls and Spark package downloads.

## Start the project

Open a terminal in the extracted project directory (the directory containing `docker-compose.yml`).

1. Create the local environment file and required folders:

   ```bash
   ./scripts/init_env.sh
   ```

   The script creates `.env` with generated local passwords. Review it if needed. **Never commit `.env` to Git.**

2. Check the Compose configuration:

   ```bash
   docker compose config
   ```

3. Build and start the services:

   ```bash
   docker compose build
   docker compose up -d
   ```

4. Check service status:

   ```bash
   docker compose ps -a
   ```

5. Check HDFS before moving on:

   ```bash
   docker compose exec namenode hdfs dfsadmin -report
   docker compose exec namenode hdfs dfs -ls /
   ```

   Wait for the NameNode and DataNode to become healthy and for the HDFS initialization service to complete.

## Validate the catalog and SQL path

Do this **before** triggering Airflow:

```bash
make catalog-check
```

This smoke test is intended to verify the critical path: Spark connects to the PostgreSQL Iceberg JDBC Catalog, creates/writes/reads an Iceberg table on HDFS, and queries it through Spark Thrift Server.

The expected success markers are:

```text
JDBC_CATALOG_HDFS_SMOKE_PASSED
SPARK_THRIFT_QUERY_PASSED
JDBC Catalog + PostgreSQL + HDFS + Spark SQL integration smoke test PASSED.
```

If this command fails, stop here and inspect the logs. Do not trigger the full DAG until the smoke test succeeds.

## Run the pipeline

Open Airflow at **http://localhost:8080**. Find and trigger:

`adventureworks_onprem_lakehouse`

Example DAG run configuration:

```json
{
  "batch_id": "demo_batch",
  "simulate_failure": false
}
```

The pipeline order is:

```text
ingest → validate → bronze → silver → quality_check → failure_injection → gold → publish
```

## Open the services

| Service | Address |
|---|---|
| Airflow | http://localhost:8080 |
| HDFS NameNode UI | http://localhost:9870 |
| Spark Master UI | http://localhost:8081 |
| Superset | http://localhost:8088 |
| Spark Thrift Server | `localhost:10000` (SQL/JDBC) |
| PostgreSQL | `localhost:5433` |

Credentials are in `.env`. Superset's SQLAlchemy connection is configured to use Spark Thrift Server:

```text
hive://spark@spark-thrift:10000/default?auth=NOSASL
```

The `hive://` scheme is used by the PyHive client for the HiveServer2 protocol; the server is Spark Thrift Server, not HiveServer2.

## Useful commands

```bash
# Check containers
 docker compose ps -a

# Follow logs
 docker compose logs -f --tail=150 namenode datanode
 docker compose logs -f --tail=150 spark-master spark-thrift
 docker compose logs -f --tail=150 airflow-scheduler superset

# Check HDFS files
 docker compose exec namenode hdfs dfs -ls -R /lakehouse

# Run unit and static checks
 make test
 make lint
 make validate-static

# Run the integration smoke test
 make catalog-check

# Run the failure/recovery demonstration (after the normal pipeline works)
 make recovery-demo

# Stop containers but preserve named volumes
 docker compose down
```

Do not run `docker compose down -v` unless you intentionally want to delete the HDFS, PostgreSQL and Superset volumes.

## Troubleshooting: NameNode is unhealthy

If `docker compose up -d` reports that `namenode` is unhealthy, the dependent services (DataNode, Spark, Airflow and Superset) may not start. Get the actual error first:

```bash
 docker compose logs --no-color --tail=200 hdfs-volume-init
 docker compose logs --no-color --tail=200 namenode-format
 docker compose logs --no-color --tail=250 namenode
 docker inspect "$(docker compose ps -q namenode)" --format '{{json .State.Health}}'
```

If the log says `/data/dfs/name` does not exist or is not accessible, the NameNode volume initialization/permissions need attention. Do not immediately delete volumes or reformat the NameNode. The NameNode volume may contain metadata; preserve it until the cause is understood. Share the `hdfs-volume-init`, `namenode-format` and `namenode` logs when troubleshooting.

## Project folders

```text
 dags/       Airflow DAG
 jobs/       Spark Bronze, Silver, Gold, quality and smoke-test jobs
 src/        Data generation, ingestion and publishing code
 config/     Hadoop and Spark configuration
 sql/        Example analytical SQL
 tests/      Unit and configuration tests
 scripts/    Environment setup, Spark submit and validation scripts
 docs/       Architecture, walkthrough, data contract and recovery notes
 superset/   Superset image/configuration
 postgres/   PostgreSQL initialization scripts
```

## Important limitations

This is a single-machine POC: one NameNode, one DataNode and replication factor 1. HDFS simple authentication and the local SQL endpoint are used for demonstration, not production security. A production deployment would need HA, multiple DataNodes, Kerberos, TLS, access controls, managed secrets, monitoring and tested backups.

The project should be considered operational only after `make catalog-check` passes on the target machine and the complete Airflow DAG succeeds. Static tests do not prove live Docker, HDFS, Spark, Iceberg, PostgreSQL or Superset integration.

## More documentation

- [`docs/architecture.mmd`](docs/architecture.mmd) — source for the architecture diagram.
- [`docs/project-walkthrough.md`](docs/project-walkthrough.md) — detailed technical walkthrough.
- [`docs/data-contract.md`](docs/data-contract.md) — datasets, keys and incremental-feed rules.
- [`docs/demo-script.md`](docs/demo-script.md) — 5–7 minute demo guide.
- [`docs/recovery.md`](docs/recovery.md) — troubleshooting, recovery and backup notes.
- [`docs/validation.md`](docs/validation.md) — validation status and test limitations.
