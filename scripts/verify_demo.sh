#!/usr/bin/env bash
# End-to-end verification queries across the stack (via kubectl + curl).
set -euo pipefail

echo "==== 1) Postgres row counts ===="
kubectl -n "${NS_POSTGRES:-postgres}" exec -i "${POSTGRES_POD:?Set POSTGRES_POD}" -- \
  env PGPASSWORD="${POSTGRES_ADMIN_PASSWORD}" \
  psql -U "${POSTGRES_ADMIN_USER:-postgres}" -d "${POSTGRES_DB:-retail_oltp}" -c "
SELECT 'orders' t, COUNT(*) FROM retail.orders
UNION ALL SELECT 'customers', COUNT(*) FROM retail.customers
UNION ALL SELECT 'products', COUNT(*) FROM retail.products;"

echo "==== 2) Data Fabric object listing (S3) ===="
AWS_ACCESS_KEY_ID="${DF_S3_ACCESS_KEY}" AWS_SECRET_ACCESS_KEY="${DF_S3_SECRET_KEY}" \
  aws --endpoint-url "${DF_S3_ENDPOINT}" s3 ls "s3://${DF_S3_BUCKET:-lakehouse-demo}/bronze/" --recursive | tail -20

echo "==== 3) Dremio gold mart counts ===="
TOKEN=$(curl -s -X POST "${DREMIO_URL}/apiv2/login" \
  -H 'Content-Type: application/json' \
  -d "{\"userName\":\"${DREMIO_USER}\",\"password\":\"${DREMIO_PASSWORD}\"}" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["token"])')
JOB=$(curl -s -X POST "${DREMIO_URL}/api/v3/sql" \
  -H "Authorization: _dremio${TOKEN}" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) AS c FROM \"LakehouseDemo\".\"gold\".\"daily_sales\""}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')
sleep 5
curl -s "${DREMIO_URL}/api/v3/job/${JOB}" -H "Authorization: _dremio${TOKEN}" | python3 -m json.tool | head -40

echo "==== 4) Airflow DAG list (filter lakehouse) ===="
kubectl -n "${NS_AIRFLOW:-airflow}" exec -i "${AIRFLOW_POD:?Set AIRFLOW_POD}" -- \
  airflow dags list | grep lakehouse || true

echo "Verification script finished."
