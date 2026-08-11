# Demo script (30–40 minutes)

Use this narrative when presenting to stakeholders.

## 1. Hook (2 min)

> “We already run Postgres, an object lake on HPE Data Fabric, Dremio, Airflow, OpenMetadata, and Superset on Kubernetes. This demo wires them into a working retail lakehouse — medallion architecture, governed gold marts, and live dashboards.”

Show architecture diagram: `docs/ARCHITECTURE.md`.

## 2. Source of truth (5 min)

In Postgres:

```sql
SELECT channel, COUNT(*), ROUND(SUM(total_amt)::numeric,2)
FROM retail.orders
GROUP BY 1
ORDER BY 2 DESC;
```

Point out OLTP is great for apps, not for heavy cross-source analytics.

## 3. Lake bronze (5 min)

Show Data Fabric bucket prefixes:

- `bronze/clickstream/`
- `bronze/inventory/`
- `bronze/orders/` (after Airflow extract)

Explain raw, immutable landing zone.

## 4. Orchestration (5 min)

Airflow UI → DAGs:

1. `lakehouse_bronze_files_ingest`
2. `lakehouse_bronze_orders_extract`
3. `lakehouse_silver_dremio_transform`
4. `lakehouse_gold_dremio_marts`

Trigger one run; show task logs uploading to S3 and calling Dremio SQL API.

## 5. Semantic layer (8 min)

Dremio SQL Runner:

```sql
SELECT region_name, SUM(gross_sales) AS sales
FROM "LakehouseDemo"."gold"."daily_sales"
GROUP BY 1
ORDER BY 2 DESC;
```

```sql
SELECT risk_status, COUNT(*)
FROM "LakehouseDemo"."gold"."inventory_risk"
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM "LakehouseDemo"."gold"."inventory_risk")
GROUP BY 1;
```

Highlight federated join: Postgres dimensions + lake facts without copying everything first.

## 6. Governance (5 min)

OpenMetadata:

- Services `postgres_retail`, `dremio_lakehouse`
- Table descriptions/tags (PII on customers)
- Optional DQ test results on `orders.order_status`

## 7. Consumption (5 min)

Superset dashboard **Acme Retail Lakehouse Demo**:

- Sales by day / channel / region
- Top products & margins
- Funnel
- Inventory risk mix

## 8. Close (2 min)

Recap path: **OLTP + Files → Bronze → Silver → Gold → Catalog → BI**, all on the customer’s existing K8s platform stack.
