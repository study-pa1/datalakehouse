-- ============================================================
-- Dremio bootstrap SQL for Lakehouse Demo
-- Run via Dremio SQL Runner or scripts/dremio_bootstrap.sh
-- Adjust source names to match your environment.
-- ============================================================

-- 1) Spaces / folders
CREATE FOLDER IF NOT EXISTS "LakehouseDemo";
CREATE FOLDER IF NOT EXISTS "LakehouseDemo"."bronze";
CREATE FOLDER IF NOT EXISTS "LakehouseDemo"."silver";
CREATE FOLDER IF NOT EXISTS "LakehouseDemo"."gold";

-- 2) Promote / format notes:
-- After attaching S3 source "hpe_datafabric", navigate to:
--   hpe_datafabric / lakehouse-demo / bronze / clickstream
-- Format as CSV (header row = true) and promote the folder as a dataset,
-- OR use auto-promote if enabled. Same for inventory.

-- 3) Silver views (idempotent)
CREATE OR REPLACE VDS "LakehouseDemo"."silver"."orders" AS
SELECT
  CAST(order_id AS BIGINT) AS order_id,
  order_number,
  CAST(customer_id AS INT) AS customer_id,
  CAST(store_id AS INT) AS store_id,
  CAST(order_ts AS TIMESTAMP) AS order_ts,
  CAST(order_ts AS DATE) AS order_date,
  UPPER(order_status) AS order_status,
  UPPER(channel) AS channel,
  payment_method,
  currency,
  CAST(subtotal_amt AS DOUBLE) AS subtotal_amt,
  CAST(discount_amt AS DOUBLE) AS discount_amt,
  CAST(tax_amt AS DOUBLE) AS tax_amt,
  CAST(shipping_amt AS DOUBLE) AS shipping_amt,
  CAST(total_amt AS DOUBLE) AS total_amt
FROM postgres_retail.retail.orders
WHERE order_status <> 'CANCELLED';

CREATE OR REPLACE VDS "LakehouseDemo"."silver"."order_items" AS
SELECT
  CAST(oi.order_item_id AS BIGINT) AS order_item_id,
  CAST(oi.order_id AS BIGINT) AS order_id,
  CAST(oi.product_id AS INT) AS product_id,
  CAST(oi.quantity AS INT) AS quantity,
  CAST(oi.unit_price AS DOUBLE) AS unit_price,
  CAST(oi.discount_amt AS DOUBLE) AS discount_amt,
  CAST(oi.line_total AS DOUBLE) AS line_total,
  CAST(o.order_ts AS TIMESTAMP) AS order_ts,
  CAST(o.order_ts AS DATE) AS order_date
FROM postgres_retail.retail.order_items oi
JOIN postgres_retail.retail.orders o ON o.order_id = oi.order_id
WHERE o.order_status <> 'CANCELLED';

CREATE OR REPLACE VDS "LakehouseDemo"."silver"."customers" AS
SELECT
  customer_id, customer_code, first_name, last_name, email,
  loyalty_tier, CAST(signup_date AS DATE) AS signup_date, city, state
FROM postgres_retail.retail.customers;

CREATE OR REPLACE VDS "LakehouseDemo"."silver"."products" AS
SELECT
  p.product_id, p.sku, p.product_name, p.brand,
  CAST(p.unit_cost AS DOUBLE) AS unit_cost,
  CAST(p.unit_price AS DOUBLE) AS unit_price,
  c.category_code, c.category_name,
  pc.category_name AS parent_category_name
FROM postgres_retail.retail.products p
JOIN postgres_retail.retail.product_categories c ON c.category_id = p.category_id
LEFT JOIN postgres_retail.retail.product_categories pc ON pc.category_id = c.parent_id
WHERE p.is_active = TRUE;

-- Clickstream from Data Fabric bronze (folder promoted as CSV dataset)
CREATE OR REPLACE VDS "LakehouseDemo"."silver"."clickstream" AS
SELECT
  event_id,
  session_id,
  CASE WHEN customer_id IS NULL OR customer_id = '' THEN NULL ELSE CAST(customer_id AS INT) END AS customer_id,
  event_type,
  event_ref,
  channel,
  CAST(event_ts AS TIMESTAMP) AS event_ts,
  CAST(event_ts AS DATE) AS event_date,
  page_url,
  device_type
FROM "hpe_datafabric"."lakehouse-demo"."bronze"."clickstream";

CREATE OR REPLACE VDS "LakehouseDemo"."silver"."inventory" AS
SELECT
  CAST(store_id AS INT) AS store_id,
  CAST(product_id AS INT) AS product_id,
  CAST(snapshot_date AS DATE) AS snapshot_date,
  CAST(on_hand_qty AS INT) AS on_hand_qty,
  CAST(reserved_qty AS INT) AS reserved_qty,
  CAST(reorder_point AS INT) AS reorder_point,
  CAST(on_hand_qty AS INT) - CAST(reserved_qty AS INT) AS available_qty,
  CASE WHEN CAST(on_hand_qty AS INT) <= CAST(reorder_point AS INT) THEN TRUE ELSE FALSE END AS below_reorder_point
FROM "hpe_datafabric"."lakehouse-demo"."bronze"."inventory";

-- 4) Gold marts
CREATE OR REPLACE VDS "LakehouseDemo"."gold"."daily_sales" AS
SELECT
  o.order_date,
  o.channel,
  s.store_code,
  s.store_name,
  s.city AS store_city,
  s.state AS store_state,
  r.region_name,
  COUNT(DISTINCT o.order_id) AS order_count,
  COUNT(DISTINCT o.customer_id) AS customer_count,
  SUM(o.total_amt) AS gross_sales,
  SUM(o.discount_amt) AS total_discount,
  AVG(o.total_amt) AS avg_order_value
FROM "LakehouseDemo"."silver"."orders" o
JOIN postgres_retail.retail.stores s ON s.store_id = o.store_id
JOIN postgres_retail.retail.regions r ON r.region_id = s.region_id
GROUP BY 1,2,3,4,5,6,7;

CREATE OR REPLACE VDS "LakehouseDemo"."gold"."customer_lifetime_value" AS
SELECT
  c.customer_id, c.customer_code, c.first_name, c.last_name,
  c.loyalty_tier, c.city, c.state, c.signup_date,
  COUNT(DISTINCT o.order_id) AS order_count,
  SUM(o.total_amt) AS lifetime_sales,
  AVG(o.total_amt) AS avg_order_value,
  MIN(o.order_ts) AS first_order_ts,
  MAX(o.order_ts) AS last_order_ts
FROM "LakehouseDemo"."silver"."customers" c
LEFT JOIN "LakehouseDemo"."silver"."orders" o ON o.customer_id = c.customer_id
GROUP BY 1,2,3,4,5,6,7,8;

CREATE OR REPLACE VDS "LakehouseDemo"."gold"."product_performance" AS
SELECT
  p.product_id, p.sku, p.product_name, p.brand,
  p.category_name, p.parent_category_name, p.unit_cost, p.unit_price,
  SUM(oi.quantity) AS units_sold,
  SUM(oi.line_total) AS revenue,
  SUM(oi.quantity * p.unit_cost) AS cogs,
  SUM(oi.line_total) - SUM(oi.quantity * p.unit_cost) AS gross_margin,
  COUNT(DISTINCT oi.order_id) AS order_count
FROM "LakehouseDemo"."silver"."order_items" oi
JOIN "LakehouseDemo"."silver"."products" p ON p.product_id = oi.product_id
GROUP BY 1,2,3,4,5,6,7,8;

CREATE OR REPLACE VDS "LakehouseDemo"."gold"."store_performance" AS
SELECT
  s.store_id, s.store_code, s.store_name, s.city, s.state, r.region_name,
  COUNT(DISTINCT o.order_id) AS order_count,
  SUM(o.total_amt) AS gross_sales,
  AVG(o.total_amt) AS avg_order_value,
  COUNT(DISTINCT o.customer_id) AS unique_customers
FROM postgres_retail.retail.stores s
JOIN postgres_retail.retail.regions r ON r.region_id = s.region_id
LEFT JOIN "LakehouseDemo"."silver"."orders" o ON o.store_id = s.store_id
GROUP BY 1,2,3,4,5,6;

CREATE OR REPLACE VDS "LakehouseDemo"."gold"."funnel_daily" AS
SELECT
  event_date, channel, device_type,
  COUNT(*) AS events,
  COUNT(DISTINCT session_id) AS sessions,
  SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
  SUM(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END) AS product_views,
  SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_carts,
  SUM(CASE WHEN event_type = 'checkout_start' THEN 1 ELSE 0 END) AS checkouts,
  SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
FROM "LakehouseDemo"."silver"."clickstream"
GROUP BY 1,2,3;

CREATE OR REPLACE VDS "LakehouseDemo"."gold"."inventory_risk" AS
SELECT
  i.snapshot_date, s.store_code, s.store_name, p.sku, p.product_name, p.category_name,
  i.on_hand_qty, i.reserved_qty, i.available_qty, i.reorder_point, i.below_reorder_point,
  CASE
    WHEN i.available_qty <= 0 THEN 'STOCKOUT'
    WHEN i.below_reorder_point THEN 'REORDER'
    WHEN i.available_qty < i.reorder_point * 1.5 THEN 'WATCH'
    ELSE 'OK'
  END AS risk_status
FROM "LakehouseDemo"."silver"."inventory" i
JOIN postgres_retail.retail.stores s ON s.store_id = i.store_id
JOIN "LakehouseDemo"."silver"."products" p ON p.product_id = i.product_id;

-- 5) Sanity checks
SELECT 'daily_sales' AS mart, COUNT(*) AS rows FROM "LakehouseDemo"."gold"."daily_sales"
UNION ALL
SELECT 'product_performance', COUNT(*) FROM "LakehouseDemo"."gold"."product_performance"
UNION ALL
SELECT 'funnel_daily', COUNT(*) FROM "LakehouseDemo"."gold"."funnel_daily"
UNION ALL
SELECT 'inventory_risk', COUNT(*) FROM "LakehouseDemo"."gold"."inventory_risk";
