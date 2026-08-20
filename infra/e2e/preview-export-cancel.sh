#!/usr/bin/env bash
set -euo pipefail

fail() {
  echo "$1" >&2
  exit 1
}

[[ "${LIVE_E2E:-}" == "true" ]] || fail "LIVE_E2E=true is required; no live actions were performed"

required=(
  E2E_KUBE_CONTEXT
  E2E_NAMESPACE
  GATEWAY_BASE_URL
  E2E_USERNAME
  E2E_PASSWORD
  E2E_CATALOG
  E2E_SCHEMA
  E2E_TABLE
  LIVE_E2E_CONFIRM
)
for variable in "${required[@]}"; do
  [[ -n "${!variable:-}" ]] || fail "$variable is required; no live actions were performed"
done

target_marker="$(printf '%s/%s' "$E2E_KUBE_CONTEXT" "$E2E_NAMESPACE" | tr '[:upper:]' '[:lower:]')"
if [[ "$target_marker" =~ (^|[-_./])(prod|production)([-_./]|$) ]]; then
  fail "production-like context or namespace is forbidden; no live actions were performed"
fi
namespace_lower="$(printf '%s' "$E2E_NAMESPACE" | tr '[:upper:]' '[:lower:]')"
case "$namespace_lower" in
  default|kube-system|kube-public|kube-node-lease)
    fail "empty/default/system namespaces are forbidden; no live actions were performed"
    ;;
esac

expected_confirmation="RUN LIVE E2E context=$E2E_KUBE_CONTEXT namespace=$E2E_NAMESPACE"
[[ "$LIVE_E2E_CONFIRM" == "$expected_confirmation" ]] || \
  fail "LIVE_E2E_CONFIRM must exactly equal: $expected_confirmation"

for command in kubectl curl jq; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done
for identifier in E2E_CATALOG E2E_SCHEMA E2E_TABLE; do
  [[ "${!identifier}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || fail "$identifier must be a simple SQL identifier"
done

resolved_context="$(kubectl config get-contexts "$E2E_KUBE_CONTEXT" -o name)"
[[ "$resolved_context" == "$E2E_KUBE_CONTEXT" ]] || fail "requested Kubernetes context does not exist"
kubectl --context "$resolved_context" get namespace "$E2E_NAMESPACE" -o name >/dev/null

timeout_seconds="${E2E_TIMEOUT_SECONDS:-180}"
[[ "$timeout_seconds" =~ ^[0-9]+$ ]] || fail "E2E_TIMEOUT_SECONDS must be an integer"
(( timeout_seconds >= 10 && timeout_seconds <= 900 )) || \
  fail "E2E_TIMEOUT_SECONDS must be between 10 and 900"

gateway_base="${GATEWAY_BASE_URL%/}"
case "$gateway_base" in
  http://*|https://*) ;;
  *) fail "GATEWAY_BASE_URL must be an absolute HTTP(S) URL" ;;
esac

echo "Live E2E target: context=$resolved_context namespace=$E2E_NAMESPACE"
echo "Actions: call the existing Gateway API; submit one Preview and one Export query; observe their Flink CR-backed lifecycle; cancel the Export query."
echo "Resources: query-scoped FlinkSessionJob/FlinkDeployment resources created by Gateway in namespace $E2E_NAMESPACE."
echo "Cleanup: best-effort cancellation of query IDs created by this script; no namespace, PVC, CRD, operator, or cluster-wide resource changes."

response_file="$(mktemp)"
created_queries=()
access_token=""
cleanup() {
  local query_id
  if [[ -n "$access_token" ]]; then
    for query_id in "${created_queries[@]:-}"; do
      [[ -n "$query_id" ]] || continue
      curl --silent --show-error --max-time 15 \
        -X POST -H "Authorization: Bearer $access_token" \
        "$gateway_base/api/queries/$query_id/cancel" >/dev/null 2>&1 || true
    done
  fi
  rm -f "$response_file"
}
trap cleanup EXIT

api_json() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local idempotency_key="${4:-}"
  local args=(--silent --show-error --max-time 30 --output "$response_file" --write-out '%{http_code}'
    -X "$method" -H 'Accept: application/json')
  [[ -z "$access_token" ]] || args+=(-H "Authorization: Bearer $access_token")
  [[ -z "$body" ]] || args+=(-H 'Content-Type: application/json' --data "$body")
  [[ -z "$idempotency_key" ]] || args+=(-H "Idempotency-Key: $idempotency_key")
  local status
  status="$(curl "${args[@]}" "$gateway_base$path")"
  [[ "$status" =~ ^2[0-9][0-9]$ ]] || fail "Gateway request failed: $method $path returned HTTP $status"
}

login_body="$(jq -nc --arg username "$E2E_USERNAME" --arg password "$E2E_PASSWORD" \
  '{username:$username,password:$password}')"
api_json POST /api/auth/login "$login_body"
access_token="$(jq -er '.accessToken | select(type == "string" and length > 0)' "$response_file")"

api_json GET /api/auth/me
jq -e '.tenantId and .requesterId' "$response_file" >/dev/null
api_json GET /api/metadata/catalogs
api_json GET "/api/metadata/$E2E_CATALOG/schemas"
api_json GET "/api/metadata/$E2E_CATALOG/$E2E_SCHEMA/tables"

wait_for_terminal() {
  local query_id="$1"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    api_json GET "/api/queries/$query_id/status"
    local status
    status="$(jq -er '.status' "$response_file")"
    case "$status" in
      FINISHED|FAILED|CANCELLED|TIMEOUT|REJECTED|CLEANED)
        printf '%s\n' "$status"
        return 0
        ;;
    esac
    sleep 2
  done
  fail "bounded wait expired for query $query_id"
}

query_sql="SELECT * FROM $E2E_TABLE LIMIT 10"
preview_body="$(jq -nc \
  --arg catalog "$E2E_CATALOG" --arg schema "$E2E_SCHEMA" --arg sql "$query_sql" \
  '{intent:"PREVIEW",catalog:$catalog,schema:$schema,sql:$sql,exportFormat:"CSV"}')"
api_json POST /api/queries "$preview_body" "live-preview-$(date +%s)-$$"
preview_id="$(jq -er '.queryId' "$response_file")"
created_queries+=("$preview_id")
preview_status="$(wait_for_terminal "$preview_id")"
[[ "$preview_status" == "FINISHED" ]] || fail "Preview query ended in $preview_status"

api_json GET "/api/queries/$preview_id/download"
download_url="$(jq -er '.downloadUrl' "$response_file")"
case "$download_url" in
  "$gateway_base"/*) ;;
  *) fail "signed download URL does not use the configured Gateway origin" ;;
esac
curl --silent --show-error --fail --max-time 30 -H "Authorization: Bearer $access_token" \
  "$download_url" >/dev/null

export_body="$(jq -nc \
  --arg catalog "$E2E_CATALOG" --arg schema "$E2E_SCHEMA" --arg sql "$query_sql" \
  '{intent:"EXPORT",catalog:$catalog,schema:$schema,sql:$sql,exportFormat:"CSV"}')"
api_json POST /api/queries "$export_body" "live-export-$(date +%s)-$$"
export_id="$(jq -er '.queryId' "$response_file")"
created_queries+=("$export_id")
api_json POST "/api/queries/$export_id/cancel"
export_status="$(wait_for_terminal "$export_id")"
[[ "$export_status" == "CANCELLED" ]] || fail "Export cancellation ended in $export_status"

api_json GET "/api/audit?limit=100"
jq -e --arg preview "$preview_id" --arg export "$export_id" \
  'any(.[]; .queryId == $preview) and any(.[]; .queryId == $export)' "$response_file" >/dev/null

echo "Live Preview/Export/cancel flow completed for context=$resolved_context namespace=$E2E_NAMESPACE"
