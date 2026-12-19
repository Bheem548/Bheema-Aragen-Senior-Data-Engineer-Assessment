"""Land raw files into idempotent append-only Bronze Iceberg tables."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import SparkSession, functions as F

from spark_common import build_spark


CATALOG = "lake"


def table_exists(spark: SparkSession, table: str) -> bool:
    try:
        spark.table(table).limit(0).count()
        return True
    except Exception:
        return False


def merge_rows(spark: SparkSession, table: str, frame, view_name: str) -> None:
    """Idempotent Bronze insert keyed by batch + source file + source row id."""
    target_columns = spark.table(table).columns
    for column_name in target_columns:
        if column_name not in frame.columns:
            frame = frame.withColumn(column_name, F.lit(None).cast("string"))
    frame = frame.select(*target_columns)
    frame.createOrReplaceTempView(view_name)
    columns_sql = ", ".join(f"`{name}`" for name in target_columns)
    values_sql = ", ".join(f"s.`{name}`" for name in target_columns)
    spark.sql(f"""
        MERGE INTO {table} t
        USING {view_name} s
        ON  t.source_batch_id = s.source_batch_id
        AND t.source_file = s.source_file
        AND t.source_row_id = s.source_row_id
        WHEN NOT MATCHED THEN INSERT ({columns_sql}) VALUES ({values_sql})
    """)


def add_sales_channel_if_missing(spark: SparkSession, table: str) -> None:
    if "sales_channel" not in spark.table(table).columns:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (sales_channel STRING)")
        print("SCHEMA_EVOLUTION: added sales_channel to " + table)


def read_raw(spark: SparkSession, batch_id: str, filename: str):
    hdfs_uri = os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
    raw_path = os.environ.get("HDFS_RAW_PATH", "/lakehouse/raw").strip("/")
    path = f"{hdfs_uri}/{raw_path}/{batch_id}/{filename}"
    df = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(path)
    return (
        df.withColumn("source_batch_id", F.lit(batch_id))
        .withColumn("source_file", F.lit(filename))
        .withColumn("ingested_at", F.current_timestamp())
    )


def main(batch_id: str) -> None:
    spark = build_spark(f"adventureworks-bronze-{batch_id}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.products (
            source_row_id BIGINT, source_batch_id STRING, source_file STRING, ingested_at TIMESTAMP,
            product_id BIGINT, subcategory_id BIGINT, sku STRING, product_name STRING,
            model_name STRING, description STRING, color STRING, product_size STRING,
            product_style STRING, product_cost DECIMAL(18,4), product_price DECIMAL(18,4)
        ) USING iceberg PARTITIONED BY (bucket(8, product_id))
        TBLPROPERTIES ('format-version'='2')
    """)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.customers (
            source_row_id BIGINT, source_batch_id STRING, source_file STRING, ingested_at TIMESTAMP,
            customer_id BIGINT, first_name STRING, last_name STRING, email STRING,
            region STRING, signup_date DATE
        ) USING iceberg PARTITIONED BY (bucket(8, customer_id))
        TBLPROPERTIES ('format-version'='2')
    """)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.sales_orders (
            source_row_id BIGINT, source_batch_id STRING, source_file STRING, ingested_at TIMESTAMP,
            sales_order_id BIGINT, customer_id BIGINT, order_date DATE, status STRING,
            source_updated_at TIMESTAMP, op STRING
        ) USING iceberg PARTITIONED BY (months(order_date))
        TBLPROPERTIES ('format-version'='2')
    """)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.sales_order_lines (
            source_row_id BIGINT, source_batch_id STRING, source_file STRING, ingested_at TIMESTAMP,
            sales_order_id BIGINT, line_number INT, product_id BIGINT, order_qty INT,
            unit_price DECIMAL(18,2), discount_amount DECIMAL(18,2),
            source_updated_at TIMESTAMP, op STRING
        ) USING iceberg PARTITIONED BY (bucket(16, sales_order_id))
        TBLPROPERTIES ('format-version'='2')
    """)

    # Product dimension from the real AdventureWorks extract.
    p = read_raw(spark, batch_id, "products.csv").selectExpr(
        "CAST(source_row_id AS BIGINT) source_row_id", "source_batch_id", "source_file", "ingested_at",
        "CAST(ProductKey AS BIGINT) product_id",
        "CAST(ProductSubcategoryKey AS BIGINT) subcategory_id",
        "ProductSKU sku", "ProductName product_name", "ModelName model_name",
        "ProductDescription description", "ProductColor color", "ProductSize product_size",
        "ProductStyle product_style", "CAST(ProductCost AS DECIMAL(18,4)) product_cost",
        "CAST(ProductPrice AS DECIMAL(18,4)) product_price",
    )
    merge_rows(spark, "lake.bronze.products", p, "stg_bronze_products")

    c = read_raw(spark, batch_id, "customers.csv").selectExpr(
        "CAST(source_row_id AS BIGINT) source_row_id", "source_batch_id", "source_file", "ingested_at",
        "CAST(customer_id AS BIGINT) customer_id", "first_name", "last_name", "email", "region",
        "CAST(signup_date AS DATE) signup_date",
    )
    merge_rows(spark, "lake.bronze.customers", c, "stg_bronze_customers")

    for filename in ("sales_orders.csv", "sales_orders_delta.csv"):
        o = read_raw(spark, batch_id, filename).selectExpr(
            "CAST(source_row_id AS BIGINT) source_row_id", "source_batch_id", "source_file", "ingested_at",
            "CAST(sales_order_id AS BIGINT) sales_order_id", "CAST(customer_id AS BIGINT) customer_id",
            "CAST(order_date AS DATE) order_date", "status",
            "CAST(source_updated_at AS TIMESTAMP) source_updated_at", "COALESCE(op, 'UPSERT') op",
        )
        merge_rows(spark, "lake.bronze.sales_orders", o, "stg_bronze_orders")

    # Load baseline lines first. Then add the new field delivered by the CDC feed.
    base = read_raw(spark, batch_id, "sales_order_lines.csv").selectExpr(
        "CAST(source_row_id AS BIGINT) source_row_id", "source_batch_id", "source_file", "ingested_at",
        "CAST(sales_order_id AS BIGINT) sales_order_id", "CAST(line_number AS INT) line_number",
        "CAST(product_id AS BIGINT) product_id", "CAST(order_qty AS INT) order_qty",
        "CAST(unit_price AS DECIMAL(18,2)) unit_price",
        "CAST(discount_amount AS DECIMAL(18,2)) discount_amount",
        "CAST(source_updated_at AS TIMESTAMP) source_updated_at", "COALESCE(op, 'UPSERT') op",
    )
    if "sales_channel" in spark.table("lake.bronze.sales_order_lines").columns:
        base = base.withColumn("sales_channel", F.lit(None).cast("string"))
    merge_rows(spark, "lake.bronze.sales_order_lines", base, "stg_bronze_lines_base")

    add_sales_channel_if_missing(spark, "lake.bronze.sales_order_lines")
    delta = read_raw(spark, batch_id, "sales_order_lines_delta.csv").selectExpr(
        "CAST(source_row_id AS BIGINT) source_row_id", "source_batch_id", "source_file", "ingested_at",
        "CAST(sales_order_id AS BIGINT) sales_order_id", "CAST(line_number AS INT) line_number",
        "CAST(product_id AS BIGINT) product_id", "CAST(order_qty AS INT) order_qty",
        "CAST(unit_price AS DECIMAL(18,2)) unit_price",
        "CAST(discount_amount AS DECIMAL(18,2)) discount_amount",
        "CAST(source_updated_at AS TIMESTAMP) source_updated_at", "COALESCE(op, 'UPSERT') op",
        "sales_channel",
    )
    merge_rows(spark, "lake.bronze.sales_order_lines", delta, "stg_bronze_lines_delta")

    for table in (
        "lake.bronze.products", "lake.bronze.customers", "lake.bronze.sales_orders",
        "lake.bronze.sales_order_lines",
    ):
        print(f"BRONZE_TABLE {table} rows={spark.table(table).count()}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    main(parser.parse_args().batch_id)
