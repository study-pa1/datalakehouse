# Data Lakehouse Demo Architecture

## Business scenario

**Acme Retail** runs stores + e-commerce. Operational orders live in **PostgreSQL**. Web/mobile clickstream and nightly inventory snapshots land as files on **HPE Data Fabric**. **Apache Airflow** orchestrates bronze extraction and Dremio SQL transforms. **Dremio** is the semantic/query engine over Postgres + the lake (medallion silver/gold VDS). **OpenMetadata** catalogs lineage and quality. **Apache Superset** serves executive dashboards from gold marts.

## Medallion layout

```
                    ┌──────────────────────┐
                    │   Apache Superset    │
                    │  (BI / dashboards)   │
                    └──────────┬───────────┘
                               │ Arrow Flight / SQL
                    ┌──────────▼───────────┐
                    │       Dremio         │
                    │  LakehouseDemo.gold  │
                    │  LakehouseDemo.silver│
                    └──────┬───────┬───────┘
                           │       │
            ┌──────────────┘       └──────────────┐
            ▼                                     ▼
   ┌─────────────────┐                 ┌──────────────────────┐
   │   PostgreSQL    │                 │  HPE Data Fabric     │
   │  retail_oltp    │                 │  s3://lakehouse-demo │
   │  (OLTP source)  │                 │  bronze/ silver/ gold│
   └────────▲────────┘                 └──────────▲───────────┘
            │                                     │
            │         ┌─────────────────┐         │
            └─────────┤ Apache Airflow  ├─────────┘
                      │  extract / sync │
                      └────────┬────────┘
                               │
                      ┌────────▼────────┐
                      │  OpenMetadata   │
                      │ catalog / DQ    │
                      └─────────────────┘
```

### Layers

| Layer | Location | Contents |
|-------|----------|----------|
| **Source** | Postgres `retail.*` | customers, products, orders, order_items, stores |
| **Bronze** | Data Fabric `bronze/` | raw CSV extracts: orders, clickstream, inventory, dims |
| **Silver** | Dremio `LakehouseDemo.silver.*` | cleaned typed VDS (orders, clickstream, inventory, …) |
| **Gold** | Dremio `LakehouseDemo.gold.*` | marts for BI (daily_sales, product_performance, …) |

## Component roles

| Component | Role in demo |
|-----------|----------------|
| PostgreSQL | System of record (OLTP) + watermark table |
| HPE Data Fabric | Durable object lake (S3 API or MapR FS) |
| Airflow | Orchestration: extract, file sync, trigger Dremio SQL |
| Dremio | Federated SQL, VDS semantic layer, optional reflections |
| OpenMetadata | Technical metadata, glossary, DQ tests, lineage |
| Superset | Charts/dashboard on gold VDS |

## Data products (gold)

1. `daily_sales` — sales by day/channel/store/region  
2. `customer_lifetime_value` — CLV by customer & loyalty tier  
3. `product_performance` — units, revenue, COGS, margin  
4. `store_performance` — store leaderboard  
5. `funnel_daily` — digital conversion funnel from clickstream  
6. `inventory_risk` — stockout / reorder / watch flags  

## Security notes (demo)

Passwords in examples are placeholders. Use Kubernetes Secrets / External Secrets in real environments. Restrict OpenMetadata JWT tokens and Dremio users to least privilege.
