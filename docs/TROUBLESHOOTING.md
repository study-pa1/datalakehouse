# Troubleshooting

## Postgres load fails

- Confirm pod/namespace: `kubectl -n postgres get pods`
- Auth: check Secret keys (`postgres-password`) match `load_postgres.sh`
- `FATAL: database "retail_oltp" does not exist` → script creates it; ensure you connect as a role that can `CREATE DATABASE`

## Data Fabric upload fails

- S3 endpoint TLS: set `DF_S3_ENDPOINT` correctly; try HTTP if your object store is internal-only
- Path-style: keep `DF_S3_PATH_STYLE=true` for most on-prem stores
- Clock skew / SignatureDoesNotMatch → check access key + secret
- MapR mode: helper pod must mount the volume at `DF_MOUNT_PATH`

## Dremio cannot see bronze CSV

1. Source `hpe_datafabric` must list the bucket  
2. Navigate to `bronze/clickstream` → **Format** as CSV with header  
3. Promote folder to dataset (or enable auto-promote)  
4. Refresh metadata on the source  
5. Re-run `dremio/sql/01_bootstrap_views.sql`

## Dremio Postgres source errors

- NetworkPolicy blocking Dremio → Postgres  
- Wrong DB name / schema (`retail`)  
- User `demo` missing `SELECT` grants  

## Airflow DAG import errors

- Missing providers: `apache-airflow-providers-postgres`, `apache-airflow-providers-amazon`  
- Missing `requests` for Dremio REST DAGs  
- Bronze path Variable wrong → mount sample-data or upload via `bootstrap_datafabric.sh` only

## Superset cannot query Dremio

- Install Dremio SQLAlchemy / Flight packages in Superset image  
- Prefer Arrow Flight port (`32010` / `31010` depending on install)  
- `UseEncryption=false` for in-cluster plaintext labs only  
- Quote identifiers: `"LakehouseDemo"."gold"."daily_sales"`

## OpenMetadata ingestion empty

- JWT expired — regenerate bot token  
- HostPort must include `/api`  
- Filter patterns too strict — temporarily remove includes  

## Reflections not accelerating

- Community Edition may lack enterprise reflection SQL — enable via UI if available  
- Otherwise rely on VDS + Dremio columnar cache for the demo
