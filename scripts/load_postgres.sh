#!/usr/bin/env bash
# Load Postgres OLTP sample data into the cluster.
# Usage:
#   export POSTGRES_POD=postgresql-0
#   export NS_POSTGRES=postgres
#   ./scripts/load_postgres.sh

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NS_POSTGRES="${NS_POSTGRES:-postgres}"
POSTGRES_POD="${POSTGRES_POD:-$(kubectl -n "$NS_POSTGRES" get pods -l app.kubernetes.io/name=postgresql -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)}"
POSTGRES_USER="${POSTGRES_ADMIN_USER:-postgres}"
POSTGRES_DB="${POSTGRES_DB:-retail_oltp}"
POSTGRES_PASSWORD="${POSTGRES_ADMIN_PASSWORD:-}"

if [[ -z "$POSTGRES_POD" ]]; then
  echo "ERROR: Could not find Postgres pod in namespace $NS_POSTGRES"
  echo "Set POSTGRES_POD explicitly."
  exit 1
fi

echo "==> Using pod $POSTGRES_POD in ns $NS_POSTGRES, db=$POSTGRES_DB"

PSQL=(kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- env PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER")

echo "==> Creating database if missing"
kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
  env PGPASSWORD="$POSTGRES_PASSWORD" \
  psql -U "$POSTGRES_USER" -d postgres -tc "SELECT 1 FROM pg_database WHERE datname='${POSTGRES_DB}'" \
  | grep -q 1 || \
kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
  env PGPASSWORD="$POSTGRES_PASSWORD" \
  psql -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE ${POSTGRES_DB};"

echo "==> Creating demo role if missing"
kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
  env PGPASSWORD="$POSTGRES_PASSWORD" \
  psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'demo') THEN
    CREATE ROLE demo LOGIN PASSWORD 'demo_pass_change_me';
  END IF;
END$$;
GRANT CONNECT ON DATABASE retail_oltp TO demo;
SQL

for f in 01_schema.sql 02_seed.sql 03_orders.sql 04_inventory.sql; do
  echo "==> Loading $f"
  kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
    env PGPASSWORD="$POSTGRES_PASSWORD" \
    psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" < "$ROOT/sample-data/postgres/$f"
done

echo "==> Granting demo privileges"
kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
  env PGPASSWORD="$POSTGRES_PASSWORD" \
  psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
GRANT USAGE ON SCHEMA retail TO demo;
GRANT SELECT ON ALL TABLES IN SCHEMA retail TO demo;
ALTER DEFAULT PRIVILEGES IN SCHEMA retail GRANT SELECT ON TABLES TO demo;
SQL

echo "==> Row counts"
kubectl -n "$NS_POSTGRES" exec -i "$POSTGRES_POD" -- \
  env PGPASSWORD="$POSTGRES_PASSWORD" \
  psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
SELECT 'customers' AS t, COUNT(*) FROM retail.customers
UNION ALL SELECT 'products', COUNT(*) FROM retail.products
UNION ALL SELECT 'orders', COUNT(*) FROM retail.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM retail.order_items
UNION ALL SELECT 'inventory_snapshots', COUNT(*) FROM retail.inventory_snapshots;
"

echo "Done."
