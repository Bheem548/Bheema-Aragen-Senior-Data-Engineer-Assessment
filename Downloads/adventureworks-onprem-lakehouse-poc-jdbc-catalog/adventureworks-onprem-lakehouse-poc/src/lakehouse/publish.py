"""Verify Gold through Spark Thrift Server and publish a batch manifest to HDFS."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime

from hdfs import InsecureClient
from pyhive import hive

from lakehouse.ingestion import safe_batch_id

LOG = logging.getLogger(__name__)


def publish_batch(batch_id: str, **_context) -> dict:
    batch_id = safe_batch_id(batch_id)
    conn = hive.Connection(
        host=os.environ.get("SQL_ENDPOINT_HOST", "spark-thrift"),
        port=int(os.environ.get("SQL_ENDPOINT_PORT", "10000")),
        username=os.environ.get("SQL_ENDPOINT_USER", "spark"),
        database="default",
        auth=os.environ.get("SQL_ENDPOINT_AUTH", "NOSASL"),
    )
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*), COALESCE(SUM(net_revenue), 0) "
            "FROM lake.gold.monthly_product_sales"
        )
        row_count, net_revenue = cur.fetchone()
        cur.close()
    finally:
        conn.close()

    manifest = {
        "batch_id": batch_id,
        "status": "PUBLISHED",
        "published_at_utc": datetime.now(UTC).isoformat(),
        "catalog": "Apache Iceberg JDBC Catalog",
        "metadata_database": "PostgreSQL / iceberg_catalog",
        "query_engine": "Apache Spark Thrift Server / Spark SQL",
        "gold_table": "lake.gold.monthly_product_sales",
        "gold_rows": int(row_count),
        "gold_net_revenue": float(net_revenue),
    }
    client = InsecureClient(
        os.environ.get("WEBHDFS_URL", "http://namenode:9870"),
        user=os.environ.get("HDFS_USER", "hadoop"),
        timeout=60,
    )
    published_root = os.environ.get("HDFS_PUBLISHED_PATH", "/lakehouse/published").rstrip("/")
    publish_dir = f"{published_root}/batches/{batch_id}"
    client.makedirs(publish_dir, permission=0o777)
    payload = json.dumps(manifest, indent=2).encode("utf-8")
    client.write(f"{publish_dir}/publish.json", data=payload, overwrite=True, encoding=None)
    LOG.info("Published batch %s to HDFS: %s", batch_id, manifest)
    return manifest
