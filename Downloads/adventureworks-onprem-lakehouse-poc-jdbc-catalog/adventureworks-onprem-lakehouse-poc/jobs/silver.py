"""Deduplicate, conform, apply CDC events and maintain curated Iceberg tables."""

from __future__ import annotations

import argparse

from spark_common import build_spark


def main(batch_id: str) -> None:
    spark = build_spark(f"adventureworks-silver-{batch_id}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    spark.sql("""
        CREATE OR REPLACE TABLE lake.silver.products
        USING iceberg PARTITIONED BY (bucket(8, product_id)) AS
        SELECT product_id, MAX(subcategory_id) subcategory_id,
               MAX(sku) sku, MAX(product_name) product_name, MAX(model_name) model_name,
               MAX(description) description, MAX(color) color,
               MAX(product_cost) product_cost, MAX(product_price) product_price
        FROM lake.bronze.products
        WHERE product_id IS NOT NULL
        GROUP BY product_id
    """)
    spark.sql("""
        CREATE OR REPLACE TABLE lake.silver.customers
        USING iceberg PARTITIONED BY (bucket(8, customer_id)) AS
        SELECT customer_id, MAX(first_name) first_name, MAX(last_name) last_name,
               MAX(email) email, MAX(region) region, MAX(signup_date) signup_date
        FROM lake.bronze.customers
        WHERE customer_id IS NOT NULL
        GROUP BY customer_id
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.silver.sales_orders (
            sales_order_id BIGINT, customer_id BIGINT, order_date DATE, status STRING,
            source_updated_at TIMESTAMP, ingested_at TIMESTAMP
        ) USING iceberg PARTITIONED BY (months(order_date))
        TBLPROPERTIES ('format-version'='2')
    """)
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW latest_orders AS
        SELECT source_row_id, sales_order_id, customer_id, order_date, status,
               source_updated_at, ingested_at, op
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY sales_order_id
                ORDER BY source_updated_at DESC, source_batch_id DESC, source_row_id DESC
            ) AS rn
            FROM lake.bronze.sales_orders
        ) ranked WHERE rn = 1
    """)
    spark.sql("""
        MERGE INTO lake.silver.sales_orders t
        USING latest_orders s
        ON t.sales_order_id = s.sales_order_id
        WHEN MATCHED AND s.op = 'DELETE' AND s.source_updated_at >= t.source_updated_at THEN DELETE
        WHEN MATCHED AND s.op = 'UPSERT' AND s.source_updated_at > t.source_updated_at
          THEN UPDATE SET customer_id=s.customer_id, order_date=s.order_date,
                          status=s.status, source_updated_at=s.source_updated_at,
                          ingested_at=s.ingested_at
        WHEN NOT MATCHED AND s.op = 'UPSERT' AND s.sales_order_id IS NOT NULL
          THEN INSERT (sales_order_id, customer_id, order_date, status, source_updated_at, ingested_at)
               VALUES (s.sales_order_id, s.customer_id, s.order_date, s.status,
                       s.source_updated_at, s.ingested_at)
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.silver.sales_order_lines (
            sales_order_id BIGINT, line_number INT, customer_id BIGINT, product_id BIGINT,
            order_date DATE, order_qty INT, unit_price DECIMAL(18,2),
            gross_amount DECIMAL(20,2), discount_amount DECIMAL(18,2),
            net_amount DECIMAL(20,2),
            source_updated_at TIMESTAMP, ingested_at TIMESTAMP,
            source_batch_id STRING, source_file STRING, source_row_id BIGINT
        ) USING iceberg PARTITIONED BY (months(order_date))
        TBLPROPERTIES ('format-version'='2')
    """)
    if "sales_channel" not in spark.table("lake.silver.sales_order_lines").columns:
        spark.sql("ALTER TABLE lake.silver.sales_order_lines ADD COLUMNS (sales_channel STRING)")
        print("SCHEMA_EVOLUTION: added sales_channel to lake.silver.sales_order_lines")

    # The window chooses one latest event for each business key. This removes
    # duplicate deliveries while preserving a newer late-arriving CDC event.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW latest_line_events AS
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY sales_order_id, line_number
                ORDER BY source_updated_at DESC, source_batch_id DESC,
                         source_file DESC, source_row_id DESC
            ) AS rn
            FROM lake.bronze.sales_order_lines
        ) ranked WHERE rn = 1
    """)
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW silver_line_merge_source AS
        SELECT l.sales_order_id, l.line_number, o.customer_id, l.product_id, o.order_date,
               l.order_qty, l.unit_price,
               CAST(l.order_qty * l.unit_price AS DECIMAL(20,2)) gross_amount,
               l.discount_amount,
               CAST((l.order_qty * l.unit_price) - l.discount_amount AS DECIMAL(20,2)) net_amount,
               l.sales_channel, l.source_updated_at, l.ingested_at,
               l.source_batch_id, l.source_file, l.source_row_id, l.op,
               CASE WHEN l.sales_order_id IS NOT NULL
                     AND l.line_number IS NOT NULL
                     AND l.product_id IS NOT NULL
                     AND p.product_id IS NOT NULL
                     AND o.sales_order_id IS NOT NULL
                     AND o.customer_id IS NOT NULL
                     AND o.order_date IS NOT NULL
                     AND l.order_qty BETWEEN 1 AND 20
                     AND l.unit_price > 0
                     AND l.discount_amount >= 0
                     AND l.discount_amount <= (l.order_qty * l.unit_price)
                    THEN TRUE ELSE FALSE END AS is_valid
        FROM latest_line_events l
        LEFT JOIN lake.silver.products p ON l.product_id = p.product_id
        LEFT JOIN lake.silver.sales_orders o ON l.sales_order_id = o.sales_order_id
    """)

    spark.sql("""
        MERGE INTO lake.silver.sales_order_lines t
        USING silver_line_merge_source s
        ON t.sales_order_id = s.sales_order_id AND t.line_number = s.line_number
        WHEN MATCHED AND s.op = 'DELETE' AND s.source_updated_at >= t.source_updated_at THEN DELETE
        WHEN MATCHED AND s.op = 'UPSERT' AND s.is_valid
             AND s.source_updated_at > t.source_updated_at
          THEN UPDATE SET customer_id=s.customer_id, product_id=s.product_id,
              order_date=s.order_date, order_qty=s.order_qty, unit_price=s.unit_price,
              gross_amount=s.gross_amount, discount_amount=s.discount_amount,
              net_amount=s.net_amount, sales_channel=s.sales_channel,
              source_updated_at=s.source_updated_at, ingested_at=s.ingested_at,
              source_batch_id=s.source_batch_id, source_file=s.source_file,
              source_row_id=s.source_row_id
        WHEN NOT MATCHED AND s.op = 'UPSERT' AND s.is_valid
          THEN INSERT (sales_order_id, line_number, customer_id, product_id, order_date,
              order_qty, unit_price, gross_amount, discount_amount, net_amount,
              sales_channel, source_updated_at, ingested_at, source_batch_id,
              source_file, source_row_id)
          VALUES (s.sales_order_id, s.line_number, s.customer_id, s.product_id, s.order_date,
              s.order_qty, s.unit_price, s.gross_amount, s.discount_amount, s.net_amount,
              s.sales_channel, s.source_updated_at, s.ingested_at, s.source_batch_id,
              s.source_file, s.source_row_id)
    """)

    for table in (
        "lake.silver.products", "lake.silver.customers", "lake.silver.sales_orders",
        "lake.silver.sales_order_lines",
    ):
        print(f"SILVER_TABLE {table} rows={spark.table(table).count()}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    main(parser.parse_args().batch_id)
