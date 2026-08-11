#!/usr/bin/env bash
# Bootstrap Dremio sources + run view SQL via REST API.
# Usage:
#   export DREMIO_URL=http://localhost:9047
#   export DREMIO_USER=dremio
#   export DREMIO_PASSWORD=dremio123
#   ./scripts/dremio_bootstrap.sh

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DREMIO_URL="${DREMIO_URL:-http://localhost:9047}"
DREMIO_USER="${DREMIO_USER:-dremio}"
DREMIO_PASSWORD="${DREMIO_PASSWORD:-dremio123}"

echo "==> Login to Dremio at $DREMIO_URL"
TOKEN=$(curl -s -X POST "$DREMIO_URL/apiv2/login" \
  -H 'Content-Type: application/json' \
  -d "{\"userName\":\"$DREMIO_USER\",\"password\":\"$DREMIO_PASSWORD\"}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["token"])')

AUTH="Authorization: _dremio${TOKEN}"

run_sql() {
  local sql="$1"
  local id
  id=$(curl -s -X POST "$DREMIO_URL/api/v3/sql" \
    -H "$AUTH" -H 'Content-Type: application/json' \
    -d "$(python3 -c 'import json,sys; print(json.dumps({"sql": sys.argv[1]}))' "$sql")" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')
  echo "  job $id"
  for _ in $(seq 1 90); do
    state=$(curl -s "$DREMIO_URL/api/v3/job/$id" -H "$AUTH" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("jobState",""))')
    case "$state" in
      COMPLETED) echo "  OK"; return 0 ;;
      FAILED|CANCELED|CANCELLED)
        curl -s "$DREMIO_URL/api/v3/job/$id" -H "$AUTH" | python3 -m json.tool | head -80
        return 1
        ;;
    esac
    sleep 2
  done
  echo "  TIMEOUT"; return 1
}

# --- Create Postgres source (idempotent-ish: ignore failure if exists) ---
echo "==> Creating Postgres source postgres_retail (if missing)"
curl -s -X POST "$DREMIO_URL/api/v3/catalog" \
  -H "$AUTH" -H 'Content-Type: application/json' \
  -d "{
    \"entityType\": \"source\",
    \"name\": \"postgres_retail\",
    \"type\": \"POSTGRES\",
    \"config\": {
      \"hostname\": \"${POSTGRES_HOST:-postgresql.postgres.svc.cluster.local}\",
      \"port\": \"${POSTGRES_PORT:-5432}\",
      \"databaseName\": \"${POSTGRES_DB:-retail_oltp}\",
      \"username\": \"${POSTGRES_DEMO_USER:-demo}\",
      \"password\": \"${POSTGRES_DEMO_PASSWORD:-demo_pass_change_me}\",
      \"authenticationType\": \"MASTER\",
      \"fetchSize\": 2000,
      \"maxIdleConns\": 8,
      \"idleTimeSec\": 60,
      \"queryTimeoutSec\": 0,
      \"useSsl\": false
    },
    \"metadataPolicy\": {
      \"authTTLMs\": 86400000,
      \"namesRefreshMs\": 3600000,
      \"datasetRefreshAfterMs\": 3600000,
      \"datasetExpireAfterMs\": 10800000,
      \"datasetUpdateMode\": \"PREFETCH_QUERIED\",
      \"deleteUnavailableDatasets\": true,
      \"autoPromoteDatasets\": true
    }
  }" | python3 -m json.tool | head -40 || true

# --- Create S3 / Data Fabric source ---
echo "==> Creating S3 source hpe_datafabric (if missing)"
curl -s -X POST "$DREMIO_URL/api/v3/catalog" \
  -H "$AUTH" -H 'Content-Type: application/json' \
  -d "{
    \"entityType\": \"source\",
    \"name\": \"hpe_datafabric\",
    \"type\": \"S3\",
    \"config\": {
      \"credentialType\": \"ACCESS_KEY\",
      \"accessKey\": \"${DF_S3_ACCESS_KEY:-CHANGE_ME}\",
      \"accessSecret\": \"${DF_S3_SECRET_KEY:-CHANGE_ME}\",
      \"secure\": false,
      \"externalBucketList\": [\"${DF_S3_BUCKET:-lakehouse-demo}\"],
      \"enableAsync\": true,
      \"rootPath\": \"/\",
      \"propertyList\": [
        {\"name\": \"fs.s3a.endpoint\", \"value\": \"${DF_S3_ENDPOINT_HOST:-objectstore-api.datafabric.svc.cluster.local:8443}\"},
        {\"name\": \"fs.s3a.path.style.access\", \"value\": \"true\"},
        {\"name\": \"fs.s3a.connection.ssl.enabled\", \"value\": \"false\"},
        {\"name\": \"dremio.s3.compat\", \"value\": \"true\"}
      ]
    },
    \"metadataPolicy\": {
      \"authTTLMs\": 86400000,
      \"namesRefreshMs\": 3600000,
      \"datasetRefreshAfterMs\": 3600000,
      \"datasetExpireAfterMs\": 10800000,
      \"datasetUpdateMode\": \"PREFETCH_QUERIED\",
      \"deleteUnavailableDatasets\": true,
      \"autoPromoteDatasets\": true
    }
  }" | python3 -m json.tool | head -40 || true

echo "==> Running bootstrap view SQL (statement by statement)"
# Split on semicolon lines that look like statements; skip comments-only
python3 - "$ROOT/dremio/sql/01_bootstrap_views.sql" <<'PY' | while IFS= read -r stmt; do
import pathlib, sys
text = pathlib.Path(sys.argv[1]).read_text()
lines = []
for line in text.splitlines():
    if line.strip().startswith("--"):
        continue
    lines.append(line)
body = "\n".join(lines)
parts = [p.strip() for p in body.split(";") if p.strip()]
for p in parts:
    print(p.replace("\n", " "))
PY
  echo "-- SQL --"
  run_sql "$stmt" || echo "WARN: statement failed (may need manual CSV promote first)"
done

echo "Dremio bootstrap finished. Promote bronze CSV folders in UI if silver.clickstream fails."
