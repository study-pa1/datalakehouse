#!/usr/bin/env bash
# Bootstrap HPE Data Fabric lakehouse bucket/folders and upload bronze sample files.
#
# Supports two modes:
#   1) S3-compatible Object Store (recommended for Dremio S3 source)
#   2) MapR FS via a helper pod with the volume mounted
#
# Usage:
#   source config/demo.env   # or export vars
#   ./scripts/bootstrap_datafabric.sh

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE="${DF_MODE:-s3}"   # s3 | mapr
BUCKET="${DF_S3_BUCKET:-lakehouse-demo}"

upload_s3() {
  local endpoint="${DF_S3_ENDPOINT:?Set DF_S3_ENDPOINT}"
  local ak="${DF_S3_ACCESS_KEY:?Set DF_S3_ACCESS_KEY}"
  local sk="${DF_S3_SECRET_KEY:?Set DF_S3_SECRET_KEY}"
  local region="${DF_S3_REGION:-us-east-1}"

  export AWS_ACCESS_KEY_ID="$ak"
  export AWS_SECRET_ACCESS_KEY="$sk"
  export AWS_DEFAULT_REGION="$region"

  local aws=(aws --endpoint-url "$endpoint")
  if [[ "${DF_S3_PATH_STYLE:-true}" == "true" ]]; then
    # Many on-prem object stores need path-style addressing
    aws=(aws --endpoint-url "$endpoint")
    export AWS_S3_FORCE_PATH_STYLE=true
  fi

  echo "==> Ensuring bucket s3://$BUCKET"
  "${aws[@]}" s3 mb "s3://$BUCKET" 2>/dev/null || true

  for layer in bronze silver gold; do
    echo "==> Creating placeholder for $layer/"
    echo "" | "${aws[@]}" s3 cp - "s3://$BUCKET/$layer/.keep"
  done

  echo "==> Uploading clickstream bronze"
  "${aws[@]}" s3 sync "$ROOT/sample-data/lake/bronze/clickstream/" \
    "s3://$BUCKET/bronze/clickstream/" --exclude "*" --include "*.csv"

  echo "==> Uploading inventory bronze"
  "${aws[@]}" s3 sync "$ROOT/sample-data/lake/bronze/inventory/" \
    "s3://$BUCKET/bronze/inventory/" --exclude "*" --include "*.csv"

  echo "==> Listing bronze prefixes"
  "${aws[@]}" s3 ls "s3://$BUCKET/bronze/" --recursive | head -40
}

upload_mapr() {
  local mount="${DF_MOUNT_PATH:?Set DF_MOUNT_PATH for mapr mode}"
  local helper_ns="${DF_HELPER_NS:-datafabric}"
  local helper_pod="${DF_HELPER_POD:-}"

  if [[ -z "$helper_pod" ]]; then
    echo "ERROR: Set DF_HELPER_POD to a pod that mounts MapR FS at $mount"
    exit 1
  fi

  echo "==> Creating medallion dirs on MapR FS via $helper_pod"
  kubectl -n "$helper_ns" exec "$helper_pod" -- bash -lc "
    mkdir -p $mount/bronze/clickstream $mount/bronze/inventory \
             $mount/bronze/orders $mount/silver $mount/gold &&
    chmod -R 775 $mount
  "

  echo "==> Copying clickstream"
  kubectl -n "$helper_ns" cp \
    "$ROOT/sample-data/lake/bronze/clickstream/." \
    "$helper_pod:$mount/bronze/clickstream/"

  echo "==> Copying inventory"
  kubectl -n "$helper_ns" cp \
    "$ROOT/sample-data/lake/bronze/inventory/." \
    "$helper_pod:$mount/bronze/inventory/"

  kubectl -n "$helper_ns" exec "$helper_pod" -- bash -lc "find $mount/bronze -type f | head -40"
}

case "$MODE" in
  s3) upload_s3 ;;
  mapr) upload_mapr ;;
  *) echo "Unknown DF_MODE=$MODE (use s3|mapr)"; exit 1 ;;
esac

echo "Data Fabric bronze bootstrap complete."
