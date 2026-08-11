"""
Lakehouse Demo DAG 1: Extract Postgres orders → bronze on HPE Data Fabric (S3).

Pipeline:
  1. Read watermark from retail.etl_watermarks
  2. Extract incremental orders + order_items
  3. Write Parquet/CSV to s3://bucket/bronze/orders/dt=YYYY-MM-DD/
  4. Advance watermark

Requires Airflow connections:
  - postgres_retail  (Postgres)
  - hpe_datafabric_s3 (AWS / S3 compatible)
"""

from __future__ import annotations

import csv
import io
import json
import logging
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "lakehouse-demo",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

BUCKET = Variable.get("lakehouse_s3_bucket", default_var="lakehouse-demo")
POSTGRES_CONN = Variable.get("lakehouse_postgres_conn", default_var="postgres_retail")
S3_CONN = Variable.get("lakehouse_s3_conn", default_var="hpe_datafabric_s3")


with DAG(
    dag_id="lakehouse_bronze_orders_extract",
    description="Extract retail orders from Postgres to Data Fabric bronze",
    default_args=DEFAULT_ARGS,
    schedule_interval="@hourly",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    tags=["lakehouse", "bronze", "postgres", "datafabric"],
    max_active_runs=1,
) as dag:

    @task()
    def get_watermark() -> str:
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN)
        row = hook.get_first(
            """
            SELECT last_watermark
            FROM retail.etl_watermarks
            WHERE pipeline_name = 'orders_to_bronze'
            """
        )
        wm = row[0] if row else datetime(2023, 12, 31)
        logger.info("Watermark: %s", wm)
        return wm.isoformat(sep=" ")

    @task()
    def extract_and_upload(watermark: str) -> dict[str, Any]:
        pg = PostgresHook(postgres_conn_id=POSTGRES_CONN)
        s3 = S3Hook(aws_conn_id=S3_CONN)

        orders_sql = """
            SELECT order_id, order_number, customer_id, store_id, order_ts,
                   order_status, channel, payment_method, currency,
                   subtotal_amt, discount_amt, tax_amt, shipping_amt, total_amt,
                   created_at, updated_at
            FROM retail.orders
            WHERE updated_at > %s
            ORDER BY updated_at, order_id
        """
        items_sql = """
            SELECT oi.order_item_id, oi.order_id, oi.product_id, oi.quantity,
                   oi.unit_price, oi.discount_amt, oi.line_total, oi.created_at,
                   o.order_ts
            FROM retail.order_items oi
            JOIN retail.orders o ON o.order_id = oi.order_id
            WHERE o.updated_at > %s
            ORDER BY oi.order_id, oi.order_item_id
        """

        order_rows = pg.get_records(orders_sql, parameters=(watermark,))
        item_rows = pg.get_records(items_sql, parameters=(watermark,))

        if not order_rows:
            logger.info("No new orders since %s", watermark)
            return {"orders": 0, "items": 0, "max_updated_at": watermark}

        run_ts = datetime.utcnow()
        dt = run_ts.strftime("%Y-%m-%d")
        batch_id = run_ts.strftime("%Y%m%dT%H%M%SZ")

        orders_buf = io.StringIO()
        ow = csv.writer(orders_buf)
        ow.writerow([
            "order_id", "order_number", "customer_id", "store_id", "order_ts",
            "order_status", "channel", "payment_method", "currency",
            "subtotal_amt", "discount_amt", "tax_amt", "shipping_amt", "total_amt",
            "created_at", "updated_at", "_extracted_at",
        ])
        max_updated = watermark
        for r in order_rows:
            updated = r[15]
            if str(updated) > str(max_updated):
                max_updated = updated
            ow.writerow(list(r) + [run_ts.isoformat(sep=" ")])

        items_buf = io.StringIO()
        iw = csv.writer(items_buf)
        iw.writerow([
            "order_item_id", "order_id", "product_id", "quantity",
            "unit_price", "discount_amt", "line_total", "created_at",
            "order_ts", "_extracted_at",
        ])
        for r in item_rows:
            iw.writerow(list(r) + [run_ts.isoformat(sep=" ")])

        orders_key = f"bronze/orders/dt={dt}/orders_{batch_id}.csv"
        items_key = f"bronze/order_items/dt={dt}/order_items_{batch_id}.csv"

        s3.load_string(orders_buf.getvalue(), key=orders_key, bucket_name=BUCKET, replace=True)
        s3.load_string(items_buf.getvalue(), key=items_key, bucket_name=BUCKET, replace=True)

        # Also land dimension snapshots for joins offline
        for table, key_prefix in [
            ("customers", "bronze/dims/customers"),
            ("products", "bronze/dims/products"),
            ("stores", "bronze/dims/stores"),
            ("regions", "bronze/dims/regions"),
            ("product_categories", "bronze/dims/product_categories"),
        ]:
            df_sql = f"SELECT * FROM retail.{table}"
            conn = pg.get_conn()
            cur = conn.cursor()
            cur.execute(df_sql)
            colnames = [d[0] for d in cur.description]
            data = cur.fetchall()
            cur.close()
            conn.close()
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(colnames)
            w.writerows(data)
            s3.load_string(
                buf.getvalue(),
                key=f"{key_prefix}/dt={dt}/{table}_{batch_id}.csv",
                bucket_name=BUCKET,
                replace=True,
            )

        meta = {
            "orders": len(order_rows),
            "items": len(item_rows),
            "max_updated_at": str(max_updated),
            "orders_key": orders_key,
            "items_key": items_key,
        }
        logger.info("Uploaded bronze batch: %s", json.dumps(meta))
        return meta

    @task()
    def advance_watermark(meta: dict[str, Any]) -> None:
        if meta.get("orders", 0) == 0:
            return
        pg = PostgresHook(postgres_conn_id=POSTGRES_CONN)
        pg.run(
            """
            UPDATE retail.etl_watermarks
            SET last_watermark = %s::timestamp,
                updated_at = NOW()
            WHERE pipeline_name = 'orders_to_bronze'
            """,
            parameters=(meta["max_updated_at"],),
        )

    wm = get_watermark()
    meta = extract_and_upload(wm)
    advance_watermark(meta)
