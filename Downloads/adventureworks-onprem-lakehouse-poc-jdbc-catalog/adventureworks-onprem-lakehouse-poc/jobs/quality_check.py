"""Blocking curated-layer data quality checks with auditable results."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

from pyspark.sql import Row, SparkSession

from spark_common import build_spark


def scalar(spark: SparkSession, query: str):
    return spark.sql(query).first()[0]


def main(batch_id: str) -> None:
    spark = build_spark(f"adventureworks-dq-{batch_id}")
    lines = "lake.silver.sales_order_lines"
    checks: list[dict] = []

    duplicate_keys = scalar(spark, f"""
        SELECT COUNT(*) FROM (
          SELECT sales_order_id, line_number FROM {lines}
          GROUP BY sales_order_id, line_number HAVING COUNT(*) > 1
        ) d
    """)
    checks.append({"name": "business_key_unique", "passed": duplicate_keys == 0,
                   "observed": str(duplicate_keys), "rule": "duplicate business keys = 0"})

    mandatory = scalar(spark, f"""
        SELECT COUNT(*) FROM {lines}
        WHERE sales_order_id IS NULL OR line_number IS NULL OR customer_id IS NULL
           OR product_id IS NULL OR order_date IS NULL OR order_qty IS NULL
           OR unit_price IS NULL OR discount_amount IS NULL
    """)
    checks.append({"name": "mandatory_fields", "passed": mandatory == 0,
                   "observed": str(mandatory), "rule": "null mandatory values = 0"})

    out_of_range = scalar(spark, f"""
        SELECT COUNT(*) FROM {lines}
        WHERE order_qty < 1 OR order_qty > 20 OR unit_price <= 0
           OR discount_amount < 0 OR discount_amount > gross_amount
    """)
    checks.append({"name": "accepted_ranges", "passed": out_of_range == 0,
                   "observed": str(out_of_range),
                   "rule": "qty 1..20, unit_price > 0, discount in [0, gross_amount]"})

    orphan_products = scalar(spark, f"""
        SELECT COUNT(*) FROM {lines} l
        LEFT ANTI JOIN lake.silver.products p ON l.product_id = p.product_id
    """)
    orphan_orders = scalar(spark, f"""
        SELECT COUNT(*) FROM {lines} l
        LEFT ANTI JOIN lake.silver.sales_orders o ON l.sales_order_id = o.sales_order_id
    """)
    orphan_customers = scalar(spark, f"""
        SELECT COUNT(*) FROM {lines} l
        LEFT ANTI JOIN lake.silver.customers c ON l.customer_id = c.customer_id
    """)
    orphan_total = orphan_products + orphan_orders + orphan_customers
    checks.append({"name": "referential_integrity", "passed": orphan_total == 0,
                   "observed": str(orphan_total),
                   "rule": "unmatched product/order/customer references = 0"})

    freshness_hours = int(os.environ.get("DQ_FRESHNESS_HOURS", "24"))
    max_ingested = spark.sql(f"SELECT MAX(ingested_at) FROM {lines}").first()[0]
    age_hours = None
    if max_ingested is not None:
        if max_ingested.tzinfo is None:
            max_ingested = max_ingested.replace(tzinfo=UTC)
        age_hours = (datetime.now(UTC) - max_ingested).total_seconds() / 3600
    fresh = age_hours is not None and age_hours <= freshness_hours
    checks.append({"name": "freshness", "passed": fresh,
                   "observed": "no rows" if age_hours is None else f"{age_hours:.3f} hours old",
                   "rule": f"latest ingested_at <= {freshness_hours} hours"})

    # Compute the expected current row count independently from Silver by
    # deduplicating the Bronze event log, applying deletes, dimensions and ranges.
    expected_count = scalar(spark, """
        WITH ranked AS (
          SELECT *, ROW_NUMBER() OVER (
            PARTITION BY sales_order_id, line_number
            ORDER BY source_updated_at DESC, source_batch_id DESC,
                     source_file DESC, source_row_id DESC
          ) rn
          FROM lake.bronze.sales_order_lines
        ), latest AS (
          SELECT * FROM ranked WHERE rn = 1 AND op = 'UPSERT'
        )
        SELECT COUNT(*)
        FROM latest l
        INNER JOIN lake.silver.sales_orders o ON l.sales_order_id = o.sales_order_id
        INNER JOIN lake.silver.products p ON l.product_id = p.product_id
        WHERE l.sales_order_id IS NOT NULL AND l.line_number IS NOT NULL
          AND l.product_id IS NOT NULL AND l.order_qty BETWEEN 1 AND 20
          AND l.unit_price > 0 AND l.discount_amount >= 0
          AND l.discount_amount <= (l.order_qty * l.unit_price)
    """)
    silver_count = scalar(spark, f"SELECT COUNT(*) FROM {lines}")
    checks.append({"name": "row_count_reconciliation", "passed": expected_count == silver_count,
                   "observed": f"silver={silver_count}; expected={expected_count}",
                   "rule": "Silver count equals valid latest Bronze UPSERT keys after deletes"})

    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS lake.audit
    """)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.audit.dq_results (
          batch_id STRING, check_name STRING, passed BOOLEAN,
          observed_value STRING, rule_description STRING,
          checked_at TIMESTAMP, details STRING
        ) USING iceberg PARTITIONED BY (batch_id)
    """)
    spark.sql(f"DELETE FROM lake.audit.dq_results WHERE batch_id = '{batch_id}'")
    checked_at = datetime.now(UTC).replace(tzinfo=None)
    result_rows = [
        Row(
            batch_id=batch_id,
            check_name=item["name"],
            passed=bool(item["passed"]),
            observed_value=item["observed"],
            rule_description=item["rule"],
            checked_at=checked_at,
            details=json.dumps(item, sort_keys=True),
        )
        for item in checks
    ]
    spark.createDataFrame(result_rows).writeTo("lake.audit.dq_results").append()

    for item in checks:
        print("DQ_RESULT " + json.dumps(item, sort_keys=True))
    failed = [item["name"] for item in checks if not item["passed"]]
    spark.stop()
    if failed:
        raise RuntimeError(f"Data quality gate failed: {failed}")
    print(f"DQ_GATE_PASSED batch_id={batch_id} checks={len(checks)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    main(parser.parse_args().batch_id)
