#!/usr/bin/env bash
set -euo pipefail

curl_bin="${CURL_BIN:-curl}"
gravitino_url="${GRAVITINO_URL:-http://gravitino:8090}"
metalake="${GRAVITINO_METALAKE:-default}"
catalog="${GRAVITINO_CATALOG:-local}"
warehouse="${GRAVITINO_WAREHOUSE:-file:///warehouse}"
warehouse_marker="${PAIMON_WAREHOUSE_MARKER:-/warehouse/.paimon-gateway-fixture-v1}"
attempts="${GRAVITINO_BOOTSTRAP_ATTEMPTS:-60}"
retry_seconds="${GRAVITINO_BOOTSTRAP_RETRY_SECONDS:-2}"

[[ "$metalake" =~ ^[A-Za-z][A-Za-z0-9_-]*$ ]] || {
  echo "invalid Gravitino metalake name: $metalake" >&2
  exit 64
}
[[ "$catalog" =~ ^[A-Za-z][A-Za-z0-9_-]*$ ]] || {
  echo "invalid Gravitino catalog name: $catalog" >&2
  exit 64
}
[[ "$attempts" =~ ^[1-9][0-9]*$ ]] || {
  echo "GRAVITINO_BOOTSTRAP_ATTEMPTS must be a positive integer" >&2
  exit 64
}
[[ "$retry_seconds" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
  echo "GRAVITINO_BOOTSTRAP_RETRY_SECONDS must be a non-negative number" >&2
  exit 64
}

gravitino_url="${gravitino_url%/}"
response_dir="$(mktemp -d)"
response_file="$response_dir/response.json"
trap 'rm -rf "$response_dir"' EXIT
http_status=""

request() {
  local method="$1"
  local url="$2"
  local payload="${3:-}"
  local args=(
    --silent
    --show-error
    --connect-timeout 3
    --max-time 20
    --output "$response_file"
    --write-out '%{http_code}'
    --request "$method"
    --header 'Accept: application/vnd.gravitino.v1+json'
  )
  if [[ -n "$payload" ]]; then
    args+=(--header 'Content-Type: application/json' --data "$payload")
  fi
  http_status="$($curl_bin "${args[@]}" "$url")" || http_status=000
}

wait_for_warehouse() {
  local attempt
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    [[ -f "$warehouse_marker" ]] && return 0
    (( attempt == attempts )) || sleep "$retry_seconds"
  done
  echo "Paimon fixture marker did not appear: $warehouse_marker" >&2
  return 1
}

wait_for_gravitino() {
  local attempt
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    request GET "$gravitino_url/api/version"
    [[ "$http_status" == 200 ]] && return 0
    (( attempt == attempts )) || sleep "$retry_seconds"
  done
  echo "Gravitino did not become ready; last HTTP status: $http_status" >&2
  cat "$response_file" >&2 2>/dev/null || true
  return 1
}

post_idempotently() {
  local url="$1"
  local payload="$2"
  local description="$3"
  local attempt
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    request POST "$url" "$payload"
    if [[ "$http_status" == 200 || "$http_status" == 409 ]]; then
      return 0
    fi
    (( attempt == attempts )) || sleep "$retry_seconds"
  done
  echo "failed to create or retain $description; last HTTP status: $http_status" >&2
  cat "$response_file" >&2 2>/dev/null || true
  return 1
}

response_contains() {
  local url="$1"
  shift
  request GET "$url"
  [[ "$http_status" == 200 ]] || return 1
  local expected
  for expected in "$@"; do
    grep -Fq "$expected" "$response_file" || return 1
  done
}

wait_for_metadata() {
  local attempt
  local catalog_url="$gravitino_url/api/metalakes/$metalake/catalogs/$catalog"
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    if response_contains "$catalog_url" \
         "\"name\":\"$catalog\"" \
         '"provider":"lakehouse-paimon"' \
         '"catalog-backend":"filesystem"' \
         "\"warehouse\":\"$warehouse\"" && \
       response_contains "$catalog_url/schemas" '"default"' && \
       response_contains "$catalog_url/schemas/default/tables" '"records"' '"wide_records"'; then
      return 0
    fi
    (( attempt == attempts )) || sleep "$retry_seconds"
  done
  echo "Gravitino catalog did not expose $catalog.default records and wide_records" >&2
  cat "$response_file" >&2 2>/dev/null || true
  return 1
}

wait_for_warehouse
wait_for_gravitino
post_idempotently \
  "$gravitino_url/api/metalakes" \
  "{\"name\":\"$metalake\",\"comment\":\"Paimon Gateway metadata\",\"properties\":{}}" \
  "metalake $metalake"
post_idempotently \
  "$gravitino_url/api/metalakes/$metalake/catalogs" \
  "{\"name\":\"$catalog\",\"type\":\"RELATIONAL\",\"provider\":\"lakehouse-paimon\",\"comment\":\"Local Paimon warehouse\",\"properties\":{\"catalog-backend\":\"filesystem\",\"warehouse\":\"$warehouse\"}}" \
  "catalog $catalog"
wait_for_metadata

echo "Gravitino metadata ready: $metalake.$catalog.default (records, wide_records)"
