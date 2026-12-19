"""Shared Spark configuration for HDFS + Apache Iceberg JDBC Catalog."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def build_spark(app_name: str) -> SparkSession:
    """Create a Spark session with one shared PostgreSQL-backed Iceberg catalog."""
    hdfs_uri = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
    postgres_user = os.environ.get("POSTGRES_USER")
    postgres_password = os.environ.get("POSTGRES_PASSWORD")
    if not postgres_user or not postgres_password:
        raise RuntimeError("POSTGRES_USER and POSTGRES_PASSWORD must be set for Iceberg JDBC Catalog")

    catalog_uri = os.environ.get(
        "ICEBERG_JDBC_URI",
        "jdbc:postgresql://postgres:5432/iceberg_catalog",
    )
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "jdbc")
        .config("spark.sql.catalog.lake.uri", catalog_uri)
        .config("spark.sql.catalog.lake.jdbc.user", postgres_user)
        .config("spark.sql.catalog.lake.jdbc.password", postgres_password)
        .config(
            "spark.sql.catalog.lake.warehouse",
            os.environ.get("HDFS_WAREHOUSE_URI", f"{hdfs_uri}/lakehouse/warehouse"),
        )
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .config("spark.hadoop.fs.defaultFS", hdfs_uri)
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SQL_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.redaction.regex", r"(?i)secret|password|token|access[.]key")
        .getOrCreate()
    )
