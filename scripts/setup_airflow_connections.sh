#!/usr/bin/env bash
# Create Airflow Variables + Connections for the lakehouse demo.
# Prereq: airflow CLI available via kubectl exec into the scheduler/webserver pod.
#
# Usage:
#   source config/demo.env
#   ./scripts/setup_airflow_connections.sh

set -euo pipefail

NS_AIRFLOW="${NS_AIRFLOW:-airflow}"
AIRFLOW_POD="${AIRFLOW_POD:-$(kubectl -n "$NS_AIRFLOW" get pods -l component=webserver -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)}"
if [[ -z "${AIRFLOW_POD}" ]]; then
  AIRFLOW_POD=$(kubectl -n "$NS_AIRFLOW" get pods -l app.kubernetes.io/component=webserver -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
fi
if [[ -z "${AIRFLOW_POD}" ]]; then
  echo "Set AIRFLOW_POD to the Airflow webserver/scheduler pod name"
  exit 1
fi

af() {
  kubectl -n "$NS_AIRFLOW" exec -i "$AIRFLOW_POD" -- airflow "$@"
}

echo "==> Using Airflow pod $AIRFLOW_POD"

# Variables
af variables set lakehouse_s3_bucket "${DF_S3_BUCKET:-lakehouse-demo}"
af variables set lakehouse_postgres_conn postgres_retail
af variables set lakehouse_s3_conn hpe_datafabric_s3
af variables set lakehouse_local_bronze_path "${AIRFLOW_BRONZE_PATH:-/opt/airflow/sample-data/lake/bronze}"
af variables set dremio_base_url "${DREMIO_URL:-http://dremio-client.dremio.svc.cluster.local:9047}"
af variables set dremio_user "${DREMIO_USER:-dremio}"
af variables set dremio_password "${DREMIO_PASSWORD:-dremio123}"
af variables set dremio_space "${DREMIO_SPACE:-LakehouseDemo}"
af variables set dremio_s3_source hpe_datafabric
af variables set dremio_pg_source postgres_retail

# Postgres connection
af connections delete postgres_retail 2>/dev/null || true
af connections add postgres_retail \
  --conn-type postgres \
  --conn-host "${POSTGRES_HOST:-postgresql.postgres.svc.cluster.local}" \
  --conn-port "${POSTGRES_PORT:-5432}" \
  --conn-login "${POSTGRES_DEMO_USER:-demo}" \
  --conn-password "${POSTGRES_DEMO_PASSWORD:-demo_pass_change_me}" \
  --conn-schema "${POSTGRES_DB:-retail_oltp}"

# S3-compatible Data Fabric connection (Airflow Amazon provider)
# Extra JSON configures custom endpoint
EXTRA=$(python3 - <<PY
import json
print(json.dumps({
  "endpoint_url": "${DF_S3_ENDPOINT:-https://objectstore-api.datafabric.svc.cluster.local:8443}",
  "region_name": "${DF_S3_REGION:-us-east-1}",
  "verify": False,
  "s3": {"addressing_style": "path"}
}))
PY
)

af connections delete hpe_datafabric_s3 2>/dev/null || true
af connections add hpe_datafabric_s3 \
  --conn-type aws \
  --conn-login "${DF_S3_ACCESS_KEY:-CHANGE_ME}" \
  --conn-password "${DF_S3_SECRET_KEY:-CHANGE_ME}" \
  --conn-extra "$EXTRA"

echo "==> Copy DAGs into Airflow (if not already git-synced)"
# Optional: kubectl cp dags — skip if you mount this repo via git-sync / PV
# kubectl -n "$NS_AIRFLOW" cp airflow/dags/. "$AIRFLOW_POD:/opt/airflow/dags/lakehouse/"

echo "Airflow connections/variables configured."
af connections list
af variables list
