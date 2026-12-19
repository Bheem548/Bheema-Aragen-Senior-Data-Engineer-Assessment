import re
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

# ROOT = Path(__file__).resolve().parents[1]

ROOT = Path("/opt/airflow/project")


def _compose() -> dict:
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text())


def test_compose_uses_hdfs_postgres_jdbc_catalog_and_spark_sql() -> None:
    compose = _compose()
    services = compose["services"]

    required = {
        "postgres", "postgres-db-init", "hdfs-volume-init", "namenode-format",
        "namenode", "datanode", "hdfs-init", "spark-master", "spark-worker",
        "spark-thrift", "airflow-init", "airflow-webserver", "airflow-scheduler",
        "superset-init", "superset",
    }
    assert required.issubset(services)

    removed = {
        "iceberg-rest", "gravitino", "hive-metastore", "hive-server", "trino",
        "minio", "resourcemanager", "nodemanager",
    }
    assert not (removed & set(services))

    assert compose["name"] == "adventureworks-onprem-lakehouse-jdbc"
    assert services["postgres"]["image"] == "postgres:16.6"
    assert services["spark-thrift"]["environment"]["ICEBERG_VERSION"] == "${ICEBERG_VERSION:-1.10.2}"
    assert services["spark-thrift"]["environment"]["ICEBERG_JDBC_URI"].startswith(
        "${ICEBERG_JDBC_URI:-jdbc:postgresql://postgres:5432/iceberg_catalog}"
    )

def _command_text(command) -> str:
    """Convert Docker Compose command values into searchable text."""
    if isinstance(command, list):
        return "\n".join(str(item) for item in command)
    return str(command)

def test_spark_catalog_configuration_is_native_iceberg_jdbc() -> None:
    common = (ROOT / "jobs/spark_common.py").read_text()
    submit = (ROOT / "scripts/spark_submit.sh").read_text()
    compose = _compose()
    # thrift_command = compose["services"]["spark-thrift"]["command"]
    thrift_command = _command_text(
    compose["services"]["spark-thrift"]["command"])

    for source in (common, submit, thrift_command):
        assert "org.apache.iceberg.spark.SparkCatalog" in source
        assert "spark.sql.catalog.lake.type" in source
        assert "jdbc" in source
        assert "jdbc:postgresql://postgres:5432/iceberg_catalog" in source or "ICEBERG_JDBC_URI" in source
        assert "spark.sql.catalog.lake.jdbc.user" in source
        assert "spark.sql.catalog.lake.jdbc.password" in source
        assert "lakehouse/warehouse" in source

    for source in (submit, thrift_command):
        assert "iceberg-spark-runtime-3.5_2.12" in source
        assert "org.postgresql:postgresql" in source

    assert '"rest"' not in common
    assert "Gravitino" not in common
    assert "thrift://hive-metastore" not in common


def test_hdfs_initialization_is_safe_and_volume_paths_match_configuration() -> None:
    compose = _compose()
    services = compose["services"]

    volume_init = services["hdfs-volume-init"]
    # format_cmd = services["namenode-format"]["command"]
    format_cmd = _command_text(services["namenode-format"]["command"])
    assert volume_init["user"] == "0:0"
    assert "/data/dfs/name" in volume_init["command"]
    assert "/data/dfs/data" in volume_init["command"]
    assert "chmod 0777" in volume_init["command"]
    assert "current/VERSION" in format_cmd
    assert "non-empty" in format_cmd
    assert "-format -nonInteractive" in format_cmd

    hdfs_xml = ET.parse(ROOT / "config/hadoop/hdfs-site.xml").getroot()
    values = {p.findtext("name"): p.findtext("value") for p in hdfs_xml.findall("property")}
    assert values["dfs.namenode.name.dir"] == "file:///data/dfs/name"
    assert values["dfs.datanode.data.dir"] == "file:///data/dfs/data"

    for service, expected in (("namenode", "namenode_data"), ("datanode", "datanode_data")):
        mounts = services[service]["volumes"]
        assert any(mount.startswith(expected + ":") for mount in mounts)


def test_spark_thrift_server_is_sql_endpoint_not_hive_metastore() -> None:
    compose = _compose()
    thrift = compose["services"]["spark-thrift"]
    # command = thrift["command"]
    command = _command_text(thrift["command"])
    assert "org.apache.spark.sql.hive.thriftserver.HiveThriftServer2" in command
    assert "spark.sql.catalog.lake.type=jdbc" in command
    assert "jdbc:postgresql://postgres:5432/iceberg_catalog" in thrift["environment"]["ICEBERG_JDBC_URI"]

    readme = (ROOT / "README.md").read_text()
    assert "hive://spark@spark-thrift:10000/default?auth=NOSASL" in readme
    assert "not Apache Hive" in readme
    assert "Spark SQL" in readme


def test_environment_templates_have_no_stale_catalog_settings_or_plaintext_secrets() -> None:
    files = [ROOT / ".env.example", ROOT / "config/environments/development.env.example",
             ROOT / "config/environments/production.env.example"]
    for path in files:
        content = path.read_text()
        assert "ICEBERG_VERSION=1.10.2" in content
        assert "ICEBERG_JDBC_URI=jdbc:postgresql://postgres:5432/iceberg_catalog" in content
        assert "POSTGRES_JDBC_VERSION=42.7.15" in content
        assert "SUPERSET_ADMIN_EMAIL=" in content
        assert "GRAVITINO" not in content
        assert "REST_CATALOG" not in content
        assert "HDFS_USER=hadoop" in content
        assert re.search(r"POSTGRES_PASSWORD=CHANGE_ME|POSTGRES_PASSWORD=", content)


def test_no_old_rest_catalog_or_gravitino_artifacts_are_referenced() -> None:
    tracked_text_paths = [
        ROOT / "README.md", ROOT / "Makefile", ROOT / "docker-compose.yml",
        ROOT / "docs/architecture.mmd", ROOT / "docs/data-contract.md",
        ROOT / "docs/demo-script.md", ROOT / "docs/project-walkthrough.md",
        ROOT / "docs/recovery.md", ROOT / "docs/validation.md",
    ]
    for path in tracked_text_paths:
        text = path.read_text()
        assert "Gravitino" not in text, path
        assert "iceberg-rest" not in text, path
        assert "rest_catalog_smoke_test" not in text, path

    for forbidden in ("Dockerfile.gravitino", "scripts/check_rest_catalog.sh",
                      "jobs/rest_catalog_smoke_test.py", "docs/rest-catalog-decision.md"):
        assert not (ROOT / forbidden).exists()


def test_compose_service_dependencies_and_named_volumes_resolve() -> None:
    compose = _compose()
    services = compose["services"]
    volumes = set(compose["volumes"])

    for service_name, service in services.items():
        dependencies = service.get("depends_on") or {}
        dependency_names = set(dependencies) if isinstance(dependencies, dict) else set(dependencies)
        assert dependency_names <= set(services), (service_name, dependency_names - set(services))

        for mount in service.get("volumes", []):
            source = mount.get("source") if isinstance(mount, dict) else str(mount).split(":", 1)[0]
            if source and not source.startswith((".", "/")):
                assert source in volumes, (service_name, source)


def test_compose_worker_resources_are_applied_as_worker_cli_options() -> None:
    worker = _compose()["services"]["spark-worker"]
    command = worker["command"]
    assert "--cores" in command
    assert "${SPARK_WORKER_CORES:-4}" in command
    assert "--memory" in command
    assert "${SPARK_WORKER_MEMORY:-4G}" in command
