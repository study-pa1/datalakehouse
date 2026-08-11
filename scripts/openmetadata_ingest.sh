#!/usr/bin/env bash
# Run OpenMetadata ingestions for Postgres + Dremio.
# Prefer running inside the OpenMetadata ingestion / airflow pod that has `metadata` CLI.
#
# Usage:
#   export OM_JWT_TOKEN=...
#   export DREMIO_PASSWORD=...
#   ./scripts/openmetadata_ingest.sh

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NS_OM="${NS_OPENMETADATA:-openmetadata}"
OM_POD="${OM_INGESTION_POD:-$(kubectl -n "$NS_OM" get pods -l app.kubernetes.io/name=ingestion -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)}"

if [[ -z "${OM_JWT_TOKEN:-}" ]]; then
  echo "Set OM_JWT_TOKEN (OpenMetadata bot / admin JWT)"
  exit 1
fi

render() {
  local src="$1"
  local dst="$2"
  envsubst < "$src" > "$dst"
}

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

render "$ROOT/openmetadata/postgres_retail.yaml" "$TMP/postgres_retail.yaml"
render "$ROOT/openmetadata/dremio_lakehouse.yaml" "$TMP/dremio_lakehouse.yaml"

if [[ -n "$OM_POD" ]]; then
  echo "==> Copying configs to $OM_POD"
  kubectl -n "$NS_OM" cp "$TMP/postgres_retail.yaml" "$OM_POD:/tmp/postgres_retail.yaml"
  kubectl -n "$NS_OM" cp "$TMP/dremio_lakehouse.yaml" "$OM_POD:/tmp/dremio_lakehouse.yaml"
  echo "==> Ingesting Postgres metadata"
  kubectl -n "$NS_OM" exec -i "$OM_POD" -- metadata ingest -c /tmp/postgres_retail.yaml
  echo "==> Ingesting Dremio metadata"
  kubectl -n "$NS_OM" exec -i "$OM_POD" -- metadata ingest -c /tmp/dremio_lakehouse.yaml
else
  echo "==> No ingestion pod found; running locally if metadata CLI is installed"
  command -v metadata >/dev/null || { echo "Install openmetadata-ingestion or set OM_INGESTION_POD"; exit 1; }
  metadata ingest -c "$TMP/postgres_retail.yaml"
  metadata ingest -c "$TMP/dremio_lakehouse.yaml"
fi

echo "OpenMetadata ingestion complete. Open the UI and verify services postgres_retail + dremio_lakehouse."
