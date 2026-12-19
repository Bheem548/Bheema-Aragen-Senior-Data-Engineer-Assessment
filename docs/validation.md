# Validation record

This file deliberately distinguishes tests that can run in a source-authoring environment from container integration tests. Static checks must never be presented as proof that the full platform works.

## Automated checks included

| Check | How to run | What it proves |
|---|---|---|
| Generator tests | `python -m pytest -q tests/test_data_generator.py` | Synthetic fixtures and data edge cases |
| Platform config tests | `python -m pytest -q tests/test_platform_config.py` | Expected services, JDBC catalog config, safe HDFS init and absence of removed services |
| Python compile | `python -m compileall -q dags src jobs tests` | Python syntax compiles |
| Lint | `ruff check .` | Ruff rules pass |
| XML parse | Included in CI | Hadoop/Spark XML is well-formed |
| YAML parse | Included in CI | Compose/workflow YAML is well-formed |
| Shell syntax | `for script in scripts/*.sh; do bash -n "$script"; done` | Shell syntax is valid |

## Required Docker integration checks (must run on target host)

| Stage | Command / evidence | Expected result |
|---|---|---|
| Compose model | `docker compose config` | No YAML/interpolation/schema errors |
| Image build/pull | `docker compose build` / `up -d` | Required containers start |
| HDFS | `hdfs dfsadmin -report` | One live DataNode; required folders exist |
| PostgreSQL | `pg_isready -d iceberg_catalog` | Catalog DB accepts connections |
| JDBC Catalog | `make catalog-check` | Spark can create/write/read Iceberg table; registration is present in PostgreSQL |
| Spark Thrift | Same `make catalog-check` | PyHive can query the table via Spark SQL |
| Airflow | Trigger DAG | All stages complete with `simulate_failure=false` |
| Data quality | Airflow task logs and `lake.audit.dq_results` | All expected checks pass |
| Recovery | `scripts/demo_failure_recovery.sh` | One intentional failure followed by same-batch successful replay |
| Superset | SQL Lab query | Gold table returns rows |

## Results recorded in this authoring environment (2026-12-19)

The following checks were executed against this project directory using Python 3.13.5 (the Airflow image itself is pinned to Python 3.11):

| Check | Result | Scope |
|---|---|---|
| `python -m pytest -q` | **11 passed** | Generator behavior and configuration assertions only |
| `python -m compileall -q dags src jobs tests scripts` | Passed | Python syntax compilation |
| `python scripts/validate_static.py` | Passed | Compose/workflow YAML parse, Compose service assertions, `.env.example` interpolation-key coverage and Hadoop/Spark XML parse |
| `for script in scripts/*.sh; do bash -n "$script"; done` | Passed | Shell syntax only |
| `./scripts/init_env.sh` smoke test | Passed | Generated required keys and set `.env` mode to `0600`; generated `.env` was removed afterward |
| ZIP integrity | **Passed** | Archive CRC/member verification with Python `zipfile.testzip()` |
| Ruff lint | **Not run** | Ruff is not installed in this environment and package download is unavailable |
| Docker Compose model/build | **Not run** | Docker Engine/CLI and Podman are not installed |

The checks above do **not** validate distributed execution or service-to-service connectivity. In particular, this environment cannot execute Docker containers. The following therefore remain unverified here:

- Docker image pulls and builds.
- NameNode/DataNode first startup and HDFS permission handling.
- PostgreSQL JDBC Catalog initialization by Spark.
- Spark Iceberg write/read against HDFS.
- Spark Thrift Server SQL query.
- Airflow end-to-end DAG run.
- Superset database connection/dashboard query.

Do not treat the package as end-to-end validated until these Docker-host checks pass. On the target machine, run `docker compose config` first, then start the services and run `make catalog-check`. Only after both markers `JDBC_CATALOG_HDFS_SMOKE_PASSED` and `SPARK_THRIFT_QUERY_PASSED` appear should the main Airflow DAG be triggered.
