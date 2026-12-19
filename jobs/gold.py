"""Build analytics-ready Iceberg Gold aggregates from Silver."""

from __future__ import annotations

import argparse

from spark_common import build_spark


def main(batch_id: str) -> None:
    spark = build_spark(f"adventureworks-gold-{batch_id}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    spark.sql("""
        CREATE OR REPLACE TABLE lake.gold.monthly_product_sales
        USING iceberg PARTITIONED BY (year, month) AS
        SELECT
            YEAR(l.order_date) AS year,
            MONTH(l.order_date) AS month,
            p.product_id,
            p.product_name,
            p.model_name,
            p.subcategory_id,
            COUNT(*) AS line_count,
            SUM(l.order_qty) AS quantity_sold,
            CAST(SUM(l.gross_amount) AS DECIMAL(22,2)) AS gross_revenue,
            CAST(SUM(l.discount_amount) AS DECIMAL(22,2)) AS total_discount,
            CAST(SUM(l.net_amount) AS DECIMAL(22,2)) AS net_revenue,
            CURRENT_TIMESTAMP() AS built_at
        FROM lake.silver.sales_order_lines l
        INNER JOIN lake.silver.products p ON l.product_id = p.product_id
        GROUP BY YEAR(l.order_date), MONTH(l.order_date), p.product_id,
                 p.product_name, p.model_name, p.subcategory_id
    """)
    spark.sql("""
        CREATE OR REPLACE TABLE lake.gold.monthly_region_sales
        USING iceberg PARTITIONED BY (year, month) AS
        SELECT
            YEAR(l.order_date) AS year,
            MONTH(l.order_date) AS month,
            c.region,
            COUNT(DISTINCT l.sales_order_id) AS order_count,
            SUM(l.order_qty) AS quantity_sold,
            CAST(SUM(l.net_amount) AS DECIMAL(22,2)) AS net_revenue,
            CURRENT_TIMESTAMP() AS built_at
        FROM lake.silver.sales_order_lines l
        INNER JOIN lake.silver.customers c ON l.customer_id = c.customer_id
        GROUP BY YEAR(l.order_date), MONTH(l.order_date), c.region
    """)
    for table in ("lake.gold.monthly_product_sales", "lake.gold.monthly_region_sales"):
        print(f"GOLD_TABLE {table} rows={spark.table(table).count()}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    main(parser.parse_args().batch_id)
