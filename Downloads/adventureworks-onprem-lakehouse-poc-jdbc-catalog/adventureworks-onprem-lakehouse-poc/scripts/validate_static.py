"""Validate source syntax and XML/YAML configuration without Docker."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    assert "services" in compose and "jobs" in workflow

    for directory in (ROOT / "config/hadoop", ROOT / "config/spark"):
        for path in sorted(directory.glob("*.xml")):
            ET.parse(path)
            print(f"XML OK: {path.relative_to(ROOT)}")

    services = compose["services"]
    env_example = ROOT / ".env.example"
    env_keys = {
        line.split("=", 1)[0]
        for line in env_example.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#") and "=" in line
    }
    compose_vars = set(re.findall(r"\$\{([A-Z][A-Z0-9_]*)", (ROOT / "docker-compose.yml").read_text()))
    # HOSTNAME is supplied by Docker automatically; every other interpolation
    # variable must be present in the checked-in template.
    missing_env = compose_vars - env_keys - {"HOSTNAME"}
    if missing_env:
        raise AssertionError(f"Missing Compose variables from .env.example: {sorted(missing_env)}")

    services = compose["services"]
    required = {
        "postgres", "postgres-db-init", "hdfs-volume-init", "namenode-format",
        "namenode", "datanode", "hdfs-init", "spark-master", "spark-worker",
        "spark-thrift", "airflow-init", "airflow-webserver", "airflow-scheduler",
        "superset-init", "superset",
    }
    missing = required - set(services)
    if missing:
        raise AssertionError(f"Missing Compose services: {sorted(missing)}")

    declared_volumes = set((compose.get("volumes") or {}).keys())
    for service_name, service in services.items():
        dependencies = service.get("depends_on") or {}
        dependency_names = dependencies.keys() if isinstance(dependencies, dict) else dependencies
        unresolved = set(dependency_names) - set(services)
        if unresolved:
            raise AssertionError(
                f"Service {service_name} has unresolved dependencies: {sorted(unresolved)}"
            )
        for mount in service.get("volumes", []):
            source = mount.get("source") if isinstance(mount, dict) else str(mount).split(":", 1)[0]
            if source and not source.startswith((".", "/")) and source not in declared_volumes:
                raise AssertionError(
                    f"Service {service_name} references undeclared named volume {source}"
                )

    forbidden = {
        "iceberg-rest", "gravitino", "hive-metastore", "hive-server", "trino",
        "minio", "resourcemanager", "nodemanager",
    }
    unexpected = forbidden & set(services)
    if unexpected:
        raise AssertionError(f"Unexpected services in the JDBC edition: {sorted(unexpected)}")

    thrift = services["spark-thrift"]
    if "spark.sql.catalog.lake.type=jdbc" not in thrift["command"]:
        raise AssertionError("Spark Thrift Server is not configured with Iceberg JDBC Catalog")

    print("Compose/workflow YAML OK")
    print("Compose service assertions OK")


if __name__ == "__main__":
    main()
