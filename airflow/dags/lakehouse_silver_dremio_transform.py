"""
Lakehouse Demo DAG 2: Bronze → Silver transforms via Dremio SQL.

Creates / refreshes silver virtual datasets (VDS) in Dremio that clean and
conform bronze files + Postgres source data.

Requires Airflow connection:
  - dremio_default  (HTTP type, or use SimpleHttpOperator + login)
  Airflow Variable:
  - dremio_base_url   e.g. http://dremio-client.dremio.svc.cluster.local:9047
  - dremio_user / dremio_password  (or use connection password)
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
S3_SOURCE = Variable.get("dremio_s3_source", default_var="hpe_datafabric")
PG_SOURCE = Variable.get("dremio_pg_source", default_var="postgres_retail")


def dremio_login() -> str:
    r = requests.post(
        f"{DREMIO_URL}/apiv2/login",
        json={"userName": DREMIO_USER, "password": DREMIO_PASSWORD},
        timeout=60,
    )
    r.raise_for_status()
    return r.json()["token"]


def dremio_sql(token: str, sql: str, timeout_sec: int = 300) -> dict[str, Any]:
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


SILVER_SQL = {
    "silver_orders": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."orders" AS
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
  CAST(total_amt AS DOUBLE) AS total_amt,
  CAST(created_at AS TIMESTAMP) AS created_at,
  CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {PG_SOURCE}.retail.orders
WHERE order_status NOT IN ('CANCELLED')
""",
    "silver_order_items": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."order_items" AS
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
FROM {PG_SOURCE}.retail.order_items oi
JOIN {PG_SOURCE}.retail.orders o ON o.order_id = oi.order_id
WHERE o.order_status NOT IN ('CANCELLED')
""",
    "silver_customers": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."customers" AS
SELECT
  CAST(customer_id AS INT) AS customer_id,
  customer_code,
  first_name,
  last_name,
  email,
  loyalty_tier,
  CAST(signup_date AS DATE) AS signup_date,
  city,
  state
FROM {PG_SOURCE}.retail.customers
""",
    "silver_products": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."products" AS
SELECT
  p.product_id,
  p.sku,
  p.product_name,
  p.brand,
  p.unit_cost,
  p.unit_price,
  c.category_code,
  c.category_name,
  pc.category_name AS parent_category_name
FROM {PG_SOURCE}.retail.products p
JOIN {PG_SOURCE}.retail.product_categories c ON c.category_id = p.category_id
LEFT JOIN {PG_SOURCE}.retail.product_categories pc ON pc.category_id = c.parent_id
WHERE p.is_active = TRUE
""",
    "silver_clickstream": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."clickstream" AS
SELECT
  event_id,
  session_id,
  CASE WHEN customer_id = '' THEN NULL ELSE CAST(customer_id AS INT) END AS customer_id,
  event_type,
  event_ref,
  channel,
  CAST(event_ts AS TIMESTAMP) AS event_ts,
  CAST(event_ts AS DATE) AS event_date,
  page_url,
  device_type
FROM "{S3_SOURCE}"."lakehouse-demo"."bronze"."clickstream"
""",
    "silver_inventory": f"""
CREATE OR REPLACE VDS "{SPACE}"."silver"."inventory" AS
SELECT
  CAST(store_id AS INT) AS store_id,
  CAST(product_id AS INT) AS product_id,
  CAST(snapshot_date AS DATE) AS snapshot_date,
  CAST(on_hand_qty AS INT) AS on_hand_qty,
  CAST(reserved_qty AS INT) AS reserved_qty,
  CAST(reorder_point AS INT) AS reorder_point,
  CAST(on_hand_qty AS INT) - CAST(reserved_qty AS INT) AS available_qty,
  CASE
    WHEN CAST(on_hand_qty AS INT) <= CAST(reorder_point AS INT) THEN TRUE
    ELSE FALSE
  END AS below_reorder_point
FROM "{S3_SOURCE}"."lakehouse-demo"."bronze"."inventory"
""",
}


with DAG(
    dag_id="lakehouse_silver_dremio_transform",
    description="Build silver VDS in Dremio over Postgres + Data Fabric bronze",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 */2 * * *",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    tags=["lakehouse", "silver", "dremio"],
) as dag:

    @task()
    def ensure_folders() -> None:
        token = dremio_login()
        for sql in [
            f'CREATE FOLDER IF NOT EXISTS "{SPACE}"',
            f'CREATE FOLDER IF NOT EXISTS "{SPACE}"."silver"',
            f'CREATE FOLDER IF NOT EXISTS "{SPACE}"."gold"',
        ]:
            try:
                dremio_sql(token, sql)
            except Exception as exc:  # folder may already exist via UI
                logger.warning("Folder ensure note: %s — %s", sql, exc)

    @task()
    def build_silver_views() -> dict[str, str]:
        token = dremio_login()
        results = {}
        for name, sql in SILVER_SQL.items():
            logger.info("Creating %s", name)
            body = dremio_sql(token, sql)
            results[name] = body.get("jobState", "UNKNOWN")
        return results

    ensure_folders() >> build_silver_views()
