-- Raw reflection recommendations for gold marts (run after views exist)
-- In Dremio UI: Dataset → Reflections → enable Raw + Aggregation as needed.
-- These SQL statements work on Dremio Enterprise; Community users should
-- enable reflections from the UI.

ALTER DATASET "LakehouseDemo"."gold"."daily_sales"
CREATE RAW REFLECTION daily_sales_raw
USING DISPLAY (
  order_date, channel, store_code, store_name, store_city, store_state,
  region_name, order_count, customer_count, gross_sales, total_discount, avg_order_value
);

ALTER DATASET "LakehouseDemo"."gold"."product_performance"
CREATE RAW REFLECTION product_perf_raw
USING DISPLAY (
  product_id, sku, product_name, brand, category_name, parent_category_name,
  unit_cost, unit_price, units_sold, revenue, cogs, gross_margin, order_count
);

ALTER DATASET "LakehouseDemo"."gold"."daily_sales"
CREATE AGGREGATE REFLECTION daily_sales_agg
USING DIMENSIONS (order_date, channel, region_name)
MEASURES (
  order_count (SUM),
  customer_count (SUM),
  gross_sales (SUM),
  avg_order_value (AVG)
);
