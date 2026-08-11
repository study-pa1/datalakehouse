# Data Lakehouse Demo

**Detailed step-by-step guide** to build an end-to-end retail analytics lakehouse on Kubernetes using components you already installed:

| Component | Role |
|-----------|------|
| **PostgreSQL** | Operational source (OLTP) |
| **HPE Data Fabric** | Object/file lake (bronze landing) |
| **Apache Airflow** | Pipeline orchestration |
| **Dremio** | Federated SQL + silver/gold semantic layer |
| **OpenMetadata** | Catalog, glossary, data quality |
| **Apache Superset** | BI dashboards on gold marts |

This repository includes **sample data**, **SQL**, **Airflow DAGs**, **OpenMetadata configs**, **Superset bootstrap code**, and **helper scripts**.

> Assumption: services are already running on Kubernetes. This guide wires them together; it does not install the platforms from scratch.

---

## Table of contents

1. [What you will build](#1-what-you-will-build)
2. [Repository layout](#2-repository-layout)
3. [Prerequisites & discovery](#3-prerequisites--discovery)
4. [Step 0 — Configure environment](#4-step-0--configure-environment)
5. [Step 1 — Generate / review sample data](#5-step-1--generate--review-sample-data)
6. [Step 2 — Load PostgreSQL (OLTP)](#6-step-2--load-postgresql-oltp)
7. [Step 3 — Bootstrap HPE Data Fabric lake](#7-step-3--bootstrap-hpe-data-fabric-lake)
8. [Step 4 — Connect Dremio sources](#8-step-4--connect-dremio-sources)
9. [Step 5 — Create silver & gold in Dremio](#9-step-5--create-silver--gold-in-dremio)
10. [Step 6 — Deploy Airflow DAGs](#10-step-6--deploy-airflow-dags)
11. [Step 7 — Catalog with OpenMetadata](#11-step-7--catalog-with-openmetadata)
12. [Step 8 — Build Superset dashboards](#12-step-8--build-superset-dashboards)
13. [Step 9 — End-to-end verification](#13-step-9--end-to-end-verification)
14. [Demo walkthrough](#14-demo-walkthrough)
15. [Optional accelerations](#15-optional-accelerations)
16. [Cleanup](#16-cleanup)

Architecture details: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · Presenter script: [`docs/DEMO_SCRIPT.md`](docs/DEMO_SCRIPT.md) · Troubleshooting: [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md)

---

## 1. What you will build

**Business story:** *Acme Retail* — multi-store + digital channels.

```
Postgres (orders/customers/products)
        \                         Clickstream + inventory CSV
         \                               /
          \                             /
           +--------> HPE Data Fabric bronze
                           |
                      Airflow DAGs
                           |
                     Dremio silver/gold VDS
                      /              \
             OpenMetadata         Superset
              (catalog/DQ)       (dashboards)
```

**Gold data products**

- `LakehouseDemo.gold.daily_sales`
- `LakehouseDemo.gold.customer_lifetime_value`
- `LakehouseDemo.gold.product_performance`
- `LakehouseDemo.gold.store_performance`
- `LakehouseDemo.gold.funnel_daily`
- `LakehouseDemo.gold.inventory_risk`

**Bundled sample volumes (defaults)**

- 200 customers, 25 products, 10 stores  
- 2,000 orders (~90 days ending 2024-12-31)  
- 90 days clickstream CSV + 30 days inventory CSV  

---

## 2. Repository layout

```
├── README.md                          ← this guide
├── config/demo.env.example            ← copy to demo.env
├── sample-data/
│   ├── postgres/                      ← schema + seed SQL
│   └── lake/bronze/{clickstream,inventory}/
├── airflow/dags/                      ← 4 demo DAGs
├── dremio/sql/                        ← VDS bootstrap SQL
├── dremio/reflections/                ← optional reflections
├── openmetadata/                      ← ingest + DQ configs
├── superset/dashboards/               ← bootstrap script
├── scripts/                           ← load / bootstrap / verify
├── k8s/jobs/                          ← optional K8s Job manifests
└── docs/                              ← architecture & demo script
```

---

## 3. Prerequisites & discovery

### Tools on your laptop / bastion

- `kubectl` context pointing at the demo cluster  
- `curl`, `python3`, `bash`  
- Optional: AWS CLI v2 (for Data Fabric S3 API), `envsubst`, port-forwards  

### Discover namespaces & endpoints

Adjust names to match your install:

```bash
kubectl get ns
kubectl -n postgres get svc,pods
kubectl -n datafabric get svc,pods      # or your DF namespace
kubectl -n dremio get svc,pods
kubectl -n airflow get svc,pods
kubectl -n openmetadata get svc,pods
kubectl -n superset get svc,pods
```

Port-forward for local UI access (examples):

```bash
kubectl -n dremio port-forward svc/dremio-client 9047:9047
kubectl -n airflow port-forward svc/airflow-webserver 8080:8080
kubectl -n openmetadata port-forward svc/openmetadata 8585:8585
kubectl -n superset port-forward svc/superset 8088:8088
```

### Required credentials you must know

| Secret | Used for |
|--------|----------|
| Postgres admin password | Load `retail_oltp` |
| Data Fabric S3 access/secret (or MapR mount pod) | Bronze upload |
| Dremio admin user/password | Sources + SQL |
| OpenMetadata JWT (ingestion bot) | Metadata ingest |
| Superset admin | Dashboard bootstrap |

---

## 4. Step 0 — Configure environment

```bash
cp config/demo.env.example config/demo.env
# Edit config/demo.env with real hosts, passwords, bucket, namespaces
set -a; source config/demo.env; set +a
```

Key variables:

| Variable | Example |
|----------|---------|
| `POSTGRES_HOST` | `postgresql.postgres.svc.cluster.local` |
| `DF_S3_ENDPOINT` | `https://objectstore-api.datafabric.svc.cluster.local:8443` |
| `DF_S3_BUCKET` | `lakehouse-demo` |
| `DREMIO_URL` / UI host | `http://localhost:9047` (via port-forward) |
| `OM_JWT_TOKEN` | OpenMetadata bot JWT |

---

## 5. Step 1 — Generate / review sample data

Pre-generated files are already in `sample-data/`. To regenerate (optional):

```bash
python3 scripts/generate_sample_data.py \
  --customers 200 --orders 2000 --days 90 --end-date 2024-12-31
```

Inspect:

```bash
head -20 sample-data/postgres/01_schema.sql
wc -l sample-data/postgres/*.sql
ls sample-data/lake/bronze/clickstream | wc -l
ls sample-data/lake/bronze/inventory | wc -l
```

### Schema highlights (`retail`)

- `customers`, `products`, `product_categories`, `regions`, `stores`  
- `orders`, `order_items`  
- `inventory_snapshots`  
- `etl_watermarks` (Airflow incremental extract)

---

## 6. Step 2 — Load PostgreSQL (OLTP)

### Option A — Helper script (exec into existing Postgres pod)

```bash
export NS_POSTGRES=postgres
export POSTGRES_POD=$(kubectl -n "$NS_POSTGRES" get pods \
  -l app.kubernetes.io/name=postgresql -o jsonpath='{.items[0].metadata.name}')
export POSTGRES_ADMIN_PASSWORD='...'   # from your secret
chmod +x scripts/*.sh
./scripts/load_postgres.sh
```

### Option B — Kubernetes Job + ConfigMap

```bash
kubectl -n postgres create configmap lakehouse-postgres-sql \
  --from-file=01_schema.sql=sample-data/postgres/01_schema.sql \
  --from-file=02_seed.sql=sample-data/postgres/02_seed.sql \
  --from-file=03_orders.sql=sample-data/postgres/03_orders.sql \
  --from-file=04_inventory.sql=sample-data/postgres/04_inventory.sql \
  --dry-run=client -o yaml | kubectl apply -f -

# Edit secret key names in k8s/jobs/postgres-load-job.yaml if needed
kubectl apply -f k8s/jobs/postgres-load-job.yaml
kubectl -n postgres logs -f job/lakehouse-load-postgres
```

### Verify

```sql
SET search_path TO retail;
SELECT COUNT(*) FROM customers;      -- 200
SELECT COUNT(*) FROM products;       -- 25
SELECT COUNT(*) FROM orders;         -- 2000
SELECT channel, COUNT(*) FROM orders GROUP BY 1;
```

Create / confirm read-only user `demo` (script does this) for Dremio & OpenMetadata.

---

## 7. Step 3 — Bootstrap HPE Data Fabric lake

### S3-compatible Object Store (recommended)

```bash
export DF_MODE=s3
# DF_S3_ENDPOINT, DF_S3_ACCESS_KEY, DF_S3_SECRET_KEY, DF_S3_BUCKET already sourced
./scripts/bootstrap_datafabric.sh
```

Creates prefixes:

```
s3://lakehouse-demo/bronze/clickstream/...
s3://lakehouse-demo/bronze/inventory/...
s3://lakehouse-demo/silver/.keep
s3://lakehouse-demo/gold/.keep
```

### MapR FS / POSIX mount mode

```bash
export DF_MODE=mapr
export DF_MOUNT_PATH=/mapr/demo.cluster.com/lakehouse
export DF_HELPER_NS=datafabric
export DF_HELPER_POD=<pod-that-mounts-mapr>
./scripts/bootstrap_datafabric.sh
```

---

## 8. Step 4 — Connect Dremio sources

You can use the **UI** or `scripts/dremio_bootstrap.sh`.

### 4a. Postgres source (`postgres_retail`)

Dremio UI → **Add Source** → PostgreSQL:

| Field | Value |
|-------|-------|
| Name | `postgres_retail` |
| Host | `postgresql.postgres.svc.cluster.local` |
| Port | `5432` |
| Database | `retail_oltp` |
| User / Password | `demo` / (your demo password) |

Enable metadata refresh / auto-promote as appropriate. Confirm you can query:

```sql
SELECT COUNT(*) FROM postgres_retail.retail.orders;
```

### 4b. HPE Data Fabric as S3 source (`hpe_datafabric`)

Dremio UI → **Add Source** → Amazon S3 (compat):

- Credential type: Access Key  
- Advanced / connection properties (typical on-prem):

| Property | Value |
|----------|-------|
| `fs.s3a.endpoint` | host:port of DF object store (no `https://`) |
| `fs.s3a.path.style.access` | `true` |
| `dremio.s3.compat` | `true` |
| `fs.s3a.connection.ssl.enabled` | `true`/`false` to match your endpoint |

Add external bucket `lakehouse-demo`. Browse to `bronze/clickstream` and `bronze/inventory`.

### 4c. Promote bronze CSV folders

For each of `clickstream` and `inventory`:

1. Open folder → **Format**  
2. Type: **CSV text**  
3. Extract header: **Yes**  
4. Field delimiter: `,`  
5. **Save & Preview** → **Promote**

Until this is done, silver clickstream/inventory VDS creation will fail.

### API bootstrap (optional)

```bash
export DREMIO_URL=http://localhost:9047
export DREMIO_USER=dremio
export DREMIO_PASSWORD='...'
export DF_S3_ENDPOINT_HOST='objectstore-api.datafabric.svc.cluster.local:8443'
./scripts/dremio_bootstrap.sh
```

---

## 9. Step 5 — Create silver & gold in Dremio

After sources + CSV promote:

### SQL Runner

Open [`dremio/sql/01_bootstrap_views.sql`](dremio/sql/01_bootstrap_views.sql) and execute (or use the bootstrap script which runs statements sequentially).

Creates:

**Silver:** `orders`, `order_items`, `customers`, `products`, `clickstream`, `inventory`  
**Gold:** `daily_sales`, `customer_lifetime_value`, `product_performance`, `store_performance`, `funnel_daily`, `inventory_risk`

### Sanity queries

```sql
SELECT region_name, SUM(gross_sales) AS sales
FROM "LakehouseDemo"."gold"."daily_sales"
GROUP BY 1 ORDER BY 2 DESC;

SELECT sku, product_name, revenue, gross_margin
FROM "LakehouseDemo"."gold"."product_performance"
ORDER BY revenue DESC LIMIT 10;

SELECT risk_status, COUNT(*) AS skus
FROM "LakehouseDemo"."gold"."inventory_risk"
GROUP BY 1;
```

---

## 10. Step 6 — Deploy Airflow DAGs

### 6a. Make DAGs visible

Copy or git-sync this repo’s `airflow/dags/` into your Airflow `dags` folder:

```bash
# Example one-shot copy into webserver/scheduler shared volume
AIRFLOW_POD=$(kubectl -n airflow get pods -l component=webserver \
  -o jsonpath='{.items[0].metadata.name}')
kubectl -n airflow cp airflow/dags/. "$AIRFLOW_POD:/opt/airflow/dags/lakehouse/"
```

If workers are separate pods, ensure the same DAG folder is shared (git-sync / PVC).

**Providers required on Airflow image**

- `apache-airflow-providers-postgres`  
- `apache-airflow-providers-amazon`  
- `requests` (Dremio REST)

### 6b. Connections & variables

```bash
export AIRFLOW_POD=...
./scripts/setup_airflow_connections.sh
```

Creates:

- Connection `postgres_retail`  
- Connection `hpe_datafabric_s3` (custom endpoint in `extra`)  
- Variables: bucket, Dremio URL/user/password, local bronze path  

### 6c. Mount sample files for file-ingest DAG (optional)

Either:

- Upload once with `bootstrap_datafabric.sh` (enough for demo), **or**  
- Mount `sample-data/lake/bronze` into workers and set Variable `lakehouse_local_bronze_path`

### 6d. Enable & run DAGs

In Airflow UI, unpause:

| DAG | Purpose |
|-----|---------|
| `lakehouse_bronze_files_ingest` | Sync clickstream/inventory CSV → DF bronze |
| `lakehouse_bronze_orders_extract` | Incremental Postgres orders → bronze |
| `lakehouse_silver_dremio_transform` | CREATE OR REPLACE silver VDS via Dremio API |
| `lakehouse_gold_dremio_marts` | CREATE OR REPLACE gold marts |

Suggested first-run order:

```text
lakehouse_bronze_files_ingest
        → lakehouse_bronze_orders_extract
        → lakehouse_silver_dremio_transform
        → lakehouse_gold_dremio_marts
```

---

## 11. Step 7 — Catalog with OpenMetadata

### 7a. Obtain JWT

OpenMetadata UI → Settings → Bots → `ingestion-bot` (or admin Settings → Tokens) → copy JWT into `OM_JWT_TOKEN`.

### 7b. Run metadata ingestion

```bash
export OM_JWT_TOKEN='...'
export DREMIO_PASSWORD='...'
./scripts/openmetadata_ingest.sh
```

Configs:

- [`openmetadata/postgres_retail.yaml`](openmetadata/postgres_retail.yaml)  
- [`openmetadata/dremio_lakehouse.yaml`](openmetadata/dremio_lakehouse.yaml)

### 7c. Annotate & quality (manual / UI)

Use [`openmetadata/annotations.yaml`](openmetadata/annotations.yaml) as a checklist:

- Tag `customers` with PII  
- Tag gold datasets `Tier.Gold`  
- Add glossary terms (Gross Sales, Gross Margin, …)  
- Create test suites from [`openmetadata/data_quality.yaml`](openmetadata/data_quality.yaml)

### 7d. Lineage talking point

Show lineage conceptually:

```text
postgres.retail.orders ──► LakehouseDemo.silver.orders ──► gold.daily_sales ──► Superset
bronze.clickstream     ──► silver.clickstream         ──► gold.funnel_daily
```

(OpenMetadata lineage depth depends on connector features / dbt / Airflow lineage integration; for the demo, document lineage in descriptions if automatic edges are limited.)

---

## 12. Step 8 — Build Superset dashboards

### 8a. Database connection

Superset → **Settings → Database connections → +**

- Name: `Dremio Lakehouse`  
- SQLAlchemy URI (Arrow Flight — preferred):

```text
dremio+flight://dremio:PASSWORD@dremio-client.dremio.svc.cluster.local:32010/?UseEncryption=false
```

> Port may be `31010`/`32010` depending on your Helm values. Install the Dremio Flight SQLAlchemy driver in the Superset image if missing (`sqlalchemy-dremio` / vendor docs for your Superset version).

Test connection → Save.

### 8b. Datasets

Create **virtual datasets** with SQL:

```sql
SELECT * FROM "LakehouseDemo"."gold"."daily_sales"
```

Repeat for: `product_performance`, `store_performance`, `funnel_daily`, `inventory_risk`, `customer_lifetime_value`.

### 8c. Automated bootstrap (optional)

```bash
SUPERSET_POD=$(kubectl -n superset get pods -l app=superset -o jsonpath='{.items[0].metadata.name}')
kubectl -n superset cp superset/dashboards/superset_bootstrap.py \
  "$SUPERSET_POD:/app/superset_bootstrap.py"
kubectl -n superset exec -i "$SUPERSET_POD" -- \
  python /app/superset_bootstrap.py
```

Creates charts + dashboard slug `acme-retail-lakehouse`.

### 8d. Recommended visuals

| Chart | Dataset | Type |
|-------|---------|------|
| Sales by Day | daily_sales | Time series |
| Sales by Channel | daily_sales | Pie |
| Sales by Region | daily_sales | Bar |
| Top Products | product_performance | Table |
| Store Leaderboard | store_performance | Table |
| Digital Funnel | funnel_daily | Funnel / bar |
| Inventory Risk Mix | inventory_risk | Pie |
| CLV by Tier | customer_lifetime_value | Bar |

---

## 13. Step 9 — End-to-end verification

```bash
export POSTGRES_POD=...
export AIRFLOW_POD=...
./scripts/verify_demo.sh
```

Checklist:

- [ ] Postgres counts match sample  
- [ ] Bronze objects listed in Data Fabric  
- [ ] Dremio gold queries return rows  
- [ ] Airflow `lakehouse_*` DAGs visible / last run success  
- [ ] OpenMetadata shows both services  
- [ ] Superset dashboard renders without SQL errors  

---

## 14. Demo walkthrough

Follow [`docs/DEMO_SCRIPT.md`](docs/DEMO_SCRIPT.md) for a timed presenter flow.

**One-liner:** *Orders stay in Postgres; events and inventory land on HPE Data Fabric; Airflow moves and transforms; Dremio publishes gold; OpenMetadata governs; Superset consumes.*

---

## 15. Optional accelerations

### Dremio Reflections

If your edition supports them, apply [`dremio/reflections/01_gold_reflections.sql`](dremio/reflections/01_gold_reflections.sql) or enable Raw/Agg reflections in the UI on gold datasets.

### Scale sample data

```bash
python3 scripts/generate_sample_data.py --customers 2000 --orders 50000 --days 180
# then re-run load_postgres.sh + bootstrap_datafabric.sh
```

### Incremental demo

1. Insert a new order in Postgres  
2. Run `lakehouse_bronze_orders_extract`  
3. Run silver + gold DAGs  
4. Refresh Superset charts  

```sql
INSERT INTO retail.orders (
  order_number, customer_id, store_id, order_ts, order_status, channel,
  payment_method, subtotal_amt, discount_amt, tax_amt, shipping_amt, total_amt
) VALUES (
  'ORD-DEMO-NEW-1', 1, 1, NOW(), 'CONFIRMED', 'WEB',
  'CARD', 100, 0, 8, 5.99, 113.99
);
INSERT INTO retail.order_items (order_id, product_id, quantity, unit_price, discount_amt, line_total)
SELECT MAX(order_id), 1, 1, 129.99, 0, 129.99 FROM retail.orders;
```

---

## 16. Cleanup

```bash
# Dremio: drop space LakehouseDemo (UI or DROP VDS ...)
# Data Fabric:
aws --endpoint-url "$DF_S3_ENDPOINT" s3 rb "s3://${DF_S3_BUCKET}" --force   # careful
# Postgres:
# DROP DATABASE retail_oltp;
# Airflow: delete DAG runs / pause DAGs
# OpenMetadata: delete services postgres_retail, dremio_lakehouse
# Superset: delete dashboard + datasets
```

---

## Code index (quick reference)

| Asset | Path |
|-------|------|
| OLTP DDL | `sample-data/postgres/01_schema.sql` |
| Seed / orders SQL | `sample-data/postgres/02_seed.sql`, `03_orders.sql` |
| Data generator | `scripts/generate_sample_data.py` |
| Bronze extract DAG | `airflow/dags/lakehouse_bronze_orders_extract.py` |
| File ingest DAG | `airflow/dags/lakehouse_bronze_files_ingest.py` |
| Silver DAG | `airflow/dags/lakehouse_silver_dremio_transform.py` |
| Gold DAG | `airflow/dags/lakehouse_gold_dremio_marts.py` |
| Dremio VDS SQL | `dremio/sql/01_bootstrap_views.sql` |
| OM ingest | `openmetadata/*.yaml` |
| Superset bootstrap | `superset/dashboards/superset_bootstrap.py` |

---

## License / intent

Demo educational materials for integrating an existing Kubernetes data platform stack into a coherent lakehouse story. Adapt hostnames, secrets, and storage modes to your HPE Data Fabric and Helm releases.
