# Source and target data contract

## Logical entities

- **Product**: AdventureWorks extract. Natural key: `ProductKey` / `product_id`.
- **Customer**: generated customer dimension. Natural key: `customer_id`.
- **Sales Order**: generated order header. Natural key: `sales_order_id`.
- **Sales Order Line**: generated transaction detail and incremental CDC feed. Natural key: `(sales_order_id, line_number)`.

## Raw landing

Python lands source CSVs into HDFS `/lakehouse/raw/<batch_id>/` using WebHDFS. The `manifest.json` lists file names, row counts, byte sizes and SHA-256 values. It is committed last with an HDFS rename; its presence means the batch is complete and immutable. On retry, ingestion reuses the committed batch.

## CDC semantics

`op` is `UPSERT` or `DELETE`. `source_updated_at` determines source event order. `order_date` is a business date and may be old for a late-arriving record; it is not a CDC watermark. A delete removes the Silver business key if its source event timestamp is not older than the current target row.

## Data defects

The fixture intentionally contains duplicate business keys, null product/quantity values and out-of-range prices. Raw and Bronze preserve defects for audit/replay. Silver selects the latest event per business key and merges only valid upserts. Data quality validates unique business keys, mandatory fields, accepted values, referential integrity, freshness and reconciliation.

## Catalog/storage boundary

Iceberg JDBC Catalog metadata (table namespace/name and current metadata-file pointers) is stored in PostgreSQL database `iceberg_catalog`. Table data and Iceberg metadata files are stored in HDFS `/lakehouse/warehouse`. PostgreSQL is not the data lake and does not hold the Parquet files.
