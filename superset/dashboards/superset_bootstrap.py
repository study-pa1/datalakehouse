"""
Superset dataset + chart bootstrap helper.

Run inside the Superset pod (or a job with superset CLI context):

  python /app/demo/superset_bootstrap.py

Requires:
  - Database connection named "Dremio Lakehouse" already created
    URI example:
      dremio+flight://dremio:PASSWORD@dremio-client.dremio.svc.cluster.local:32010/?UseEncryption=false
  - Gold VDS available in Dremio
"""

from __future__ import annotations

import logging

from superset import create_app

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("superset_bootstrap")

DATABASE_NAME = "Dremio Lakehouse"
DASHBOARD_TITLE = "Acme Retail Lakehouse Demo"

DATASETS = [
    {
        "table_name": "daily_sales",
        "schema": "LakehouseDemo.gold",
        # Some Dremio dialects expose schema differently; try alternate if needed
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."daily_sales"',
    },
    {
        "table_name": "product_performance",
        "schema": "LakehouseDemo.gold",
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."product_performance"',
    },
    {
        "table_name": "store_performance",
        "schema": "LakehouseDemo.gold",
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."store_performance"',
    },
    {
        "table_name": "funnel_daily",
        "schema": "LakehouseDemo.gold",
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."funnel_daily"',
    },
    {
        "table_name": "inventory_risk",
        "schema": "LakehouseDemo.gold",
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."inventory_risk"',
    },
    {
        "table_name": "customer_lifetime_value",
        "schema": "LakehouseDemo.gold",
        "sql": 'SELECT * FROM "LakehouseDemo"."gold"."customer_lifetime_value"',
    },
]


def main() -> None:
    app = create_app()
    with app.app_context():
        from superset.extensions import db
        from superset.models.core import Database
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one_or_none()
        if not database:
            raise SystemExit(
                f'Database "{DATABASE_NAME}" not found. Create it in Superset UI first '
                "(SQLAlchemy URI pointing at Dremio Arrow Flight)."
            )

        dataset_ids = {}
        for spec in DATASETS:
            existing = (
                db.session.query(SqlaTable)
                .filter_by(table_name=spec["table_name"], database_id=database.id)
                .one_or_none()
            )
            if existing:
                # Refresh SQL virtual dataset definition
                existing.sql = spec["sql"]
                existing.schema = spec.get("schema")
                tbl = existing
                logger.info("Updated dataset %s", spec["table_name"])
            else:
                tbl = SqlaTable(
                    table_name=spec["table_name"],
                    schema=spec.get("schema"),
                    sql=spec["sql"],
                    database=database,
                )
                db.session.add(tbl)
                db.session.flush()
                logger.info("Created dataset %s", spec["table_name"])
            try:
                tbl.fetch_metadata()
            except Exception as exc:  # noqa: BLE001
                logger.warning("fetch_metadata for %s: %s", spec["table_name"], exc)
            dataset_ids[spec["table_name"]] = tbl.id

        def upsert_chart(name: str, table_key: str, viz_type: str, params: str) -> Slice:
            slc = db.session.query(Slice).filter_by(slice_name=name).one_or_none()
            if not slc:
                slc = Slice(slice_name=name)
                db.session.add(slc)
            slc.datasource_type = "table"
            slc.datasource_id = dataset_ids[table_key]
            slc.viz_type = viz_type
            slc.params = params
            return slc

        charts = [
            upsert_chart(
                "Sales by Day",
                "daily_sales",
                "echarts_timeseries_line",
                '{"metrics":["gross_sales"],"groupby":[],"x_axis":"order_date","time_grain_sqla":"P1D"}',
            ),
            upsert_chart(
                "Sales by Channel",
                "daily_sales",
                "pie",
                '{"metric":"gross_sales","groupby":["channel"]}',
            ),
            upsert_chart(
                "Sales by Region",
                "daily_sales",
                "bar",
                '{"metrics":["gross_sales"],"groupby":["region_name"]}',
            ),
            upsert_chart(
                "Top Products by Revenue",
                "product_performance",
                "table",
                '{"all_columns":["sku","product_name","category_name","units_sold","revenue","gross_margin"],"order_by_cols":["[\\"revenue\\", false]"]}',
            ),
            upsert_chart(
                "Store Leaderboard",
                "store_performance",
                "table",
                '{"all_columns":["store_code","store_name","region_name","order_count","gross_sales","avg_order_value","unique_customers"]}',
            ),
            upsert_chart(
                "Digital Funnel",
                "funnel_daily",
                "funnel",
                '{"groupby":["event_date"],"metrics":["page_views","product_views","add_to_carts","checkouts","purchases"]}',
            ),
            upsert_chart(
                "Inventory Risk Mix",
                "inventory_risk",
                "pie",
                '{"metric":"count","groupby":["risk_status"]}',
            ),
            upsert_chart(
                "CLV by Loyalty Tier",
                "customer_lifetime_value",
                "bar",
                '{"metrics":["lifetime_sales"],"groupby":["loyalty_tier"]}',
            ),
        ]
        db.session.flush()

        dash = db.session.query(Dashboard).filter_by(dashboard_title=DASHBOARD_TITLE).one_or_none()
        if not dash:
            dash = Dashboard(dashboard_title=DASHBOARD_TITLE, slug="acme-retail-lakehouse")
            db.session.add(dash)
        dash.slices = charts
        # Simple responsive layout positions (Superset 3.x style may adjust in UI)
        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": [f"CHART-{c.id}" for c in charts],
            },
        }
        for i, c in enumerate(charts):
            position[f"CHART-{c.id}"] = {
                "type": "CHART",
                "id": f"CHART-{c.id}",
                "children": [],
                "meta": {
                    "chartId": c.id,
                    "height": 50,
                    "width": 6 if i % 2 == 0 else 6,
                    "sliceName": c.slice_name,
                },
            }
        dash.position_json = __import__("json").dumps(position)
        db.session.commit()
        logger.info("Dashboard ready: %s (slug=%s)", DASHBOARD_TITLE, dash.slug)


if __name__ == "__main__":
    main()
