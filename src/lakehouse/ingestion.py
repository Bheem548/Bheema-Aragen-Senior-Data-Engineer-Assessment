"""Download public source data and land immutable batches in Apache HDFS via WebHDFS."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from datetime import UTC, datetime
from pathlib import Path

import requests
from hdfs import InsecureClient

from lakehouse.data_generator import PRODUCT_SOURCE_URL, generate_demo_files

LOG = logging.getLogger(__name__)


def _hdfs_client() -> InsecureClient:
    """Create a WebHDFS client for the local, simple-authentication POC cluster."""
    return InsecureClient(
        os.environ.get("WEBHDFS_URL", "http://namenode:9870"),
        user=os.environ.get("HDFS_USER", "hadoop"),
        timeout=60,
    )


def _raw_root() -> str:
    return os.environ.get("HDFS_RAW_PATH", "/lakehouse/raw").rstrip("/")


def _read_json(client: InsecureClient, path: str) -> dict:
    with client.read(path) as reader:
        return json.loads(reader.read().decode("utf-8"))


def safe_batch_id(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_")
    if not cleaned:
        raise ValueError("batch_id must contain at least one alphanumeric character")
    return cleaned[:100]


def ingest_to_hdfs(batch_id: str) -> dict:
    batch_id = safe_batch_id(batch_id)
    data_root = Path(os.environ.get("DATA_ROOT", "/opt/airflow/data"))
    client = _hdfs_client()
    batch_path = f"{_raw_root()}/{batch_id}"
    manifest_path = f"{batch_path}/manifest.json"

    # A committed manifest marks the batch as immutable. Retries reuse the
    # original files and timestamps instead of regenerating CDC events.
    existing = client.status(manifest_path, strict=False)
    if existing:
        manifest = _read_json(client, manifest_path)
        if manifest.get("batch_id") != batch_id:
            raise ValueError(f"Manifest batch id does not match requested batch: {batch_id}")
        LOG.info("Reusing immutable HDFS raw batch %s", batch_id)
        return manifest

    reference_dir = data_root / "reference"
    generated_dir = data_root / "generated" / batch_id
    reference_dir.mkdir(parents=True, exist_ok=True)
    product_csv = reference_dir / "AdventureWorks_Products.csv"

    if not product_csv.exists():
        LOG.info("Downloading AdventureWorks product source from %s", PRODUCT_SOURCE_URL)
        response = requests.get(PRODUCT_SOURCE_URL, timeout=(10, 60))
        response.raise_for_status()
        product_csv.write_bytes(response.content)

    counts = generate_demo_files(generated_dir, product_csv)
    client.makedirs(batch_path, permission=0o777)
    uploaded = []
    for path in sorted(generated_dir.glob("*.csv")):
        body = path.read_bytes()
        key = f"{batch_id}/{path.name}"
        hdfs_file = f"{batch_path}/{path.name}"
        # Overwrite is safe before the manifest is committed. A retry after a
        # committed manifest exits above and does not touch any source file.
        client.write(hdfs_file, data=body, overwrite=True, encoding=None)
        uploaded.append(
            {
                "key": key,
                "rows": counts[path.name],
                "bytes": len(body),
                "sha256": hashlib.sha256(body).hexdigest(),
            }
        )
        LOG.info("Landed hdfs://namenode:8020%s rows=%s", hdfs_file, counts[path.name])

    manifest = {
        "batch_id": batch_id,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source": PRODUCT_SOURCE_URL,
        "storage": "HDFS",
        "raw_path": f"hdfs://namenode:8020{batch_path}",
        "uploaded_files": uploaded,
        "order_line_baseline_rows": counts["sales_order_lines.csv"],
        "order_line_delta_rows": counts["sales_order_lines_delta.csv"],
        "minimum_order_line_rows": 100_000,
    }

    # Commit the manifest last via HDFS rename. Its presence means all data
    # files landed and the batch can be treated as immutable/replayable.
    temp_manifest = f"{manifest_path}.tmp"
    manifest_body = json.dumps(manifest, indent=2).encode("utf-8")
    client.write(temp_manifest, data=manifest_body, overwrite=True, encoding=None)
    client.rename(temp_manifest, manifest_path)
    LOG.info("Committed HDFS batch manifest %s", manifest_path)
    return manifest


def validate_raw_batch(batch_id: str, **_context) -> dict:
    batch_id = safe_batch_id(batch_id)
    client = _hdfs_client()
    batch_path = f"{_raw_root()}/{batch_id}"
    manifest_path = f"{batch_path}/manifest.json"
    if not client.status(manifest_path, strict=False):
        raise FileNotFoundError(f"HDFS batch manifest is missing: {manifest_path}")
    manifest = _read_json(client, manifest_path)
    required = {
        "products.csv",
        "customers.csv",
        "sales_orders.csv",
        "sales_order_lines.csv",
        "sales_orders_delta.csv",
        "sales_order_lines_delta.csv",
    }
    landed = {item["key"].rsplit("/", 1)[-1] for item in manifest["uploaded_files"]}
    missing = required - landed
    if missing:
        raise ValueError(f"Missing required source files: {sorted(missing)}")
    if manifest["order_line_baseline_rows"] < 100_000:
        raise ValueError("Baseline order-line feed must contain at least 100,000 rows")

    for item in manifest["uploaded_files"]:
        if item["bytes"] <= 0:
            raise ValueError(f"Empty source file: {item['key']}")
        hdfs_file = f"{batch_path}/{item['key'].rsplit('/', 1)[-1]}"
        with client.read(hdfs_file) as reader:
            body = reader.read()
        actual_sha256 = hashlib.sha256(body).hexdigest()
        if len(body) != item["bytes"] or actual_sha256 != item["sha256"]:
            raise ValueError(f"Checksum/size mismatch for HDFS file: {hdfs_file}")

    LOG.info("Validated HDFS raw batch %s: %d files", batch_id, len(landed))
    return manifest
