"""
Lakehouse Demo DAG 3: Silver → Gold marts in Dremio.

Builds business-ready gold datasets for Superset dashboards:
  - gold.daily_sales
  - gold.customer_lifetime_value
  - gold.product_performance
  - gold.store_performance
  - gold.funnel_daily
  - gold.inventory_risk
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta
from typing import Any

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "lakehouse-demo",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

DREMIO_URL = Variable.get(
    "dremio_base_url",
    default_var="http://dremio-client.dremio.svc.cluster.local:9047",
)
DREMIO_USER = Variable.get("dremio_user", default_var="dremio")
DREMIO_PASSWORD = Variable.get("dremio_password", default_var="dremio123")
SPACE = Variable.get("dremio_space", default_var="LakehouseDemo")
PG_SOURCE = Variable.get("dremio_pg_source", default_var="postgres_retail")


def dremio_login() -> str:
    r = requests.post(
        f"{DREMIO_URL}/apiv2/login",
        json={"userName": DREMIO_USER, "password": DREMIO_PASSWORD},
        timeout=60,
    )
    r.raise_for_status()
    return r.json()["token"]


def dremio_sql(token: str, sql: str, timeout_sec: int = 600) -> dict[str, Any]:
    headers = {"Authorization": f"_dremio{token}", "Content-Type": "application/json"}
    r = requests.post(
        f"{DREMIO_URL}/api/v3/sql",
        headers=headers,
        json={"sql": sql},
        timeout=60,
    )
    r.raise_for_status()
    job_id = r.json()["id"]
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        jr = requests.get(f"{DREMIO_URL}/api/v3/job/{job_id}", headers=headers, timeout=30)
        jr.raise_for_status()
        body = jr.json()
        state = body.get("jobState")
        if state == "COMPLETED":
            return body
        if state in ("FAILED", "CANCELED", "CANCELLED"):
            raise RuntimeError(f"Dremio job {job_id} {state}: {json.dumps(body)[:2000]}")
        time.sleep(2)
    raise TimeoutError(f"Dremio job {job_id} timed out")


GOLD_SQL = {
    "daily_sales": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."daily_sales" AS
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
  SUM(o.tax_amt) AS total_tax,
  AVG(o.total_amt) AS avg_order_value
FROM "{SPACE}"."silver"."orders" o
JOIN {PG_SOURCE}.retail.stores s ON s.store_id = o.store_id
JOIN {PG_SOURCE}.retail.regions r ON r.region_id = s.region_id
GROUP BY 1,2,3,4,5,6,7
""",
    "customer_lifetime_value": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."customer_lifetime_value" AS
SELECT
  c.customer_id,
  c.customer_code,
  c.first_name,
  c.last_name,
  c.loyalty_tier,
  c.city,
  c.state,
  c.signup_date,
  COUNT(DISTINCT o.order_id) AS order_count,
  SUM(o.total_amt) AS lifetime_sales,
  AVG(o.total_amt) AS avg_order_value,
  MIN(o.order_ts) AS first_order_ts,
  MAX(o.order_ts) AS last_order_ts,
  DATEDIFF(MAX(o.order_date), MIN(o.order_date)) AS customer_active_days
FROM "{SPACE}"."silver"."customers" c
LEFT JOIN "{SPACE}"."silver"."orders" o ON o.customer_id = c.customer_id
GROUP BY 1,2,3,4,5,6,7,8
""",
    "product_performance": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."product_performance" AS
SELECT
  p.product_id,
  p.sku,
  p.product_name,
  p.brand,
  p.category_name,
  p.parent_category_name,
  p.unit_cost,
  p.unit_price,
  SUM(oi.quantity) AS units_sold,
  SUM(oi.line_total) AS revenue,
  SUM(oi.quantity * p.unit_cost) AS cogs,
  SUM(oi.line_total) - SUM(oi.quantity * p.unit_cost) AS gross_margin,
  COUNT(DISTINCT oi.order_id) AS order_count
FROM "{SPACE}"."silver"."order_items" oi
JOIN "{SPACE}"."silver"."products" p ON p.product_id = oi.product_id
GROUP BY 1,2,3,4,5,6,7,8
""",
    "store_performance": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."store_performance" AS
SELECT
  s.store_id,
  s.store_code,
  s.store_name,
  s.city,
  s.state,
  r.region_name,
  COUNT(DISTINCT o.order_id) AS order_count,
  SUM(o.total_amt) AS gross_sales,
  AVG(o.total_amt) AS avg_order_value,
  COUNT(DISTINCT o.customer_id) AS unique_customers
FROM {PG_SOURCE}.retail.stores s
JOIN {PG_SOURCE}.retail.regions r ON r.region_id = s.region_id
LEFT JOIN "{SPACE}"."silver"."orders" o ON o.store_id = s.store_id
GROUP BY 1,2,3,4,5,6
""",
    "funnel_daily": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."funnel_daily" AS
SELECT
  event_date,
  channel,
  device_type,
  COUNT(*) AS events,
  COUNT(DISTINCT session_id) AS sessions,
  SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
  SUM(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END) AS product_views,
  SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_carts,
  SUM(CASE WHEN event_type = 'checkout_start' THEN 1 ELSE 0 END) AS checkouts,
  SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
FROM "{SPACE}"."silver"."clickstream"
GROUP BY 1,2,3
""",
    "inventory_risk": f"""
CREATE OR REPLACE VDS "{SPACE}"."gold"."inventory_risk" AS
SELECT
  i.snapshot_date,
  s.store_code,
  s.store_name,
  p.sku,
  p.product_name,
  p.category_name,
  i.on_hand_qty,
  i.reserved_qty,
  i.available_qty,
  i.reorder_point,
  i.below_reorder_point,
  CASE
    WHEN i.available_qty <= 0 THEN 'STOCKOUT'
    WHEN i.below_reorder_point THEN 'REORDER'
    WHEN i.available_qty < i.reorder_point * 1.5 THEN 'WATCH'
    ELSE 'OK'
  END AS risk_status
FROM "{SPACE}"."silver"."inventory" i
JOIN {PG_SOURCE}.retail.stores s ON s.store_id = i.store_id
JOIN "{SPACE}"."silver"."products" p ON p.product_id = i.product_id
""",
}


with DAG(
    dag_id="lakehouse_gold_dremio_marts",
    description="Build gold analytics marts in Dremio for Superset",
    default_args=DEFAULT_ARGS,
    schedule_interval="30 */2 * * *",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    tags=["lakehouse", "gold", "dremio", "superset"],
) as dag:

    @task()
    def build_gold_marts() -> dict[str, str]:
        token = dremio_login()
        # Ensure gold folder
        try:
            dremio_sql(token, f'CREATE FOLDER IF NOT EXISTS "{SPACE}"."gold"')
        except Exception as exc:
            logger.warning("gold folder: %s", exc)
        results = {}
        for name, sql in GOLD_SQL.items():
            logger.info("Creating gold.%s", name)
            body = dremio_sql(token, sql)
            results[name] = body.get("jobState", "UNKNOWN")
        return results

    build_gold_marts()
