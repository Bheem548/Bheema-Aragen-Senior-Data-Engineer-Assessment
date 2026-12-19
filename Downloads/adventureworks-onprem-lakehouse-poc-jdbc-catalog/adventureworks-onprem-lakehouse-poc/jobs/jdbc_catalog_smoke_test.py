"""Create, write and read an Iceberg table through JDBC Catalog + HDFS."""

from __future__ import annotations

import argparse

from spark_common import build_spark


def main(batch_id: str) -> None:
    spark = build_spark(f"iceberg-jdbc-catalog-smoke-{batch_id}")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.validation")
        spark.sql("""
            CREATE OR REPLACE TABLE lake.validation.catalog_smoke_test (
                id BIGINT,
                check_name STRING,
                executed_at TIMESTAMP
            ) USING iceberg
        """)
        spark.sql("""
            INSERT INTO lake.validation.catalog_smoke_test
            VALUES (1, 'jdbc_catalog_hdfs_roundtrip', current_timestamp())
        """)
        result = spark.sql(
            "SELECT COUNT(*) AS row_count, MAX(check_name) AS check_name "
            "FROM lake.validation.catalog_smoke_test"
        ).first()
        if result.row_count != 1 or result.check_name != "jdbc_catalog_hdfs_roundtrip":
            raise RuntimeError(f"Iceberg JDBC/HDFS smoke test failed: {result}")

        location = spark.sql(
            "DESCRIBE EXTENDED lake.validation.catalog_smoke_test"
        ).where("col_name = 'Location'").select("data_type").first()
        if not location or not location.data_type.startswith("hdfs://namenode:8020/"):
            raise RuntimeError(f"Expected HDFS table location, found: {location}")

        print(
            "JDBC_CATALOG_HDFS_SMOKE_PASSED "
            f"catalog=lake table=validation.catalog_smoke_test rows={result.row_count} "
            f"location={location.data_type}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", default="catalog_smoke")
    main(parser.parse_args().batch_id)
