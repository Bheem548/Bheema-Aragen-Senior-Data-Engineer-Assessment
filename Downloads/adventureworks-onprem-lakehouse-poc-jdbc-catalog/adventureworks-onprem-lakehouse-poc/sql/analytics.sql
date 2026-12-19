-- Run these statements through Spark Thrift Server (Beeline/PyHive) or Superset SQL Lab.
-- The JDBC endpoint implements the HiveServer2 protocol, but query execution is Spark SQL.

SHOW NAMESPACES IN lake;
SHOW TABLES IN lake.silver;

-- 1. Monthly net revenue trend.
SELECT `year`, `month`, SUM(net_revenue) AS net_revenue
FROM lake.gold.monthly_product_sales
GROUP BY `year`, `month`
ORDER BY `year`, `month`;

-- 2. Top 10 products by net revenue.
SELECT product_id, product_name, model_name,
       SUM(quantity_sold) AS quantity_sold,
       SUM(net_revenue) AS net_revenue
FROM lake.gold.monthly_product_sales
GROUP BY product_id, product_name, model_name
ORDER BY net_revenue DESC
LIMIT 10;

-- 3. Subcategory contribution by year.
SELECT `year`, subcategory_id,
       SUM(net_revenue) AS net_revenue,
       ROUND(100.0 * SUM(net_revenue) /
         SUM(SUM(net_revenue)) OVER (PARTITION BY `year`), 2) AS revenue_share_pct
FROM lake.gold.monthly_product_sales
GROUP BY `year`, subcategory_id
ORDER BY `year`, net_revenue DESC;

-- 4. Region-level trend.
SELECT `year`, `month`, region, order_count, quantity_sold, net_revenue
FROM lake.gold.monthly_region_sales
ORDER BY `year`, `month`, net_revenue DESC;

-- 5. Validate the curated business key.
SELECT sales_order_id, line_number, COUNT(*) AS row_count
FROM lake.silver.sales_order_lines
GROUP BY sales_order_id, line_number
HAVING COUNT(*) > 1;

-- 6. Data-quality history.
SELECT batch_id, check_name, passed, observed_value, rule_description, checked_at
FROM lake.audit.dq_results
ORDER BY checked_at DESC, check_name;

-- 7. Inspect schema evolution.
DESCRIBE lake.silver.sales_order_lines;
SELECT sales_channel, COUNT(*) AS line_count
FROM lake.silver.sales_order_lines
GROUP BY sales_channel
ORDER BY line_count DESC;

-- 8. Iceberg snapshots.
SELECT committed_at, snapshot_id, parent_id, operation
FROM lake.silver.sales_order_lines.snapshots
ORDER BY committed_at DESC
LIMIT 20;
