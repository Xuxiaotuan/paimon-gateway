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
  E2E_GATEWAY_SERVICE
  E2E_GATEWAY_SERVICE_PORT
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

[[ -z "${GATEWAY_BASE_URL:-}" ]] || \
  fail "GATEWAY_BASE_URL is not accepted in live mode; the Gateway target must be resolved from Kubernetes Service"

context_lower="$(printf '%s' "$E2E_KUBE_CONTEXT" | tr '[:upper:]' '[:lower:]')"
namespace_lower="$(printf '%s' "$E2E_NAMESPACE" | tr '[:upper:]' '[:lower:]')"
if [[ "$context_lower" == *prod* || "$namespace_lower" == *prod* ]]; then
  fail "production-like context or namespace is forbidden; no live actions were performed"
fi
case "$context_lower/$namespace_lower" in
  default/*|*/default|*/kube-system|*/kube-public|*/kube-node-lease)
    fail "empty/default context or namespace is forbidden; no live actions were performed"
    ;;
esac
nonproduction_marker='(^|[-_./])(dev|development|stage|staging|test|qa|sandbox|local)([-_./]|$)'
if [[ ! "$context_lower" =~ $nonproduction_marker || ! "$namespace_lower" =~ $nonproduction_marker ]]; then
  fail "context and namespace must each contain an explicit nonproduction marker; no live actions were performed"
fi

[[ "$E2E_GATEWAY_SERVICE" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || \
  fail "E2E_GATEWAY_SERVICE must be a lowercase Kubernetes Service name"
[[ "$E2E_GATEWAY_SERVICE_PORT" =~ ^[0-9]+$ ]] || \
  fail "E2E_GATEWAY_SERVICE_PORT must be an integer"
(( E2E_GATEWAY_SERVICE_PORT >= 1 && E2E_GATEWAY_SERVICE_PORT <= 65535 )) || \
  fail "E2E_GATEWAY_SERVICE_PORT must be between 1 and 65535"

live_actions="preview,export,cancel,audit"
expected_confirmation="RUN LIVE E2E context=$E2E_KUBE_CONTEXT namespace=$E2E_NAMESPACE service=$E2E_GATEWAY_SERVICE:$E2E_GATEWAY_SERVICE_PORT actions=$live_actions"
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
if ! service_ports="$(kubectl --context "$resolved_context" -n "$E2E_NAMESPACE" \
    get service "$E2E_GATEWAY_SERVICE" \
    -o 'jsonpath={range .spec.ports[*]}{.name}{"="}{.port}{"\n"}{end}')"; then
  fail "configured Gateway Service does not exist in context=$resolved_context namespace=$E2E_NAMESPACE"
fi
grep -Eq "^[^=]*=${E2E_GATEWAY_SERVICE_PORT}$" <<<"$service_ports" || \
  fail "configured Gateway Service does not expose port $E2E_GATEWAY_SERVICE_PORT"

timeout_seconds="${E2E_TIMEOUT_SECONDS:-180}"
[[ "$timeout_seconds" =~ ^[0-9]+$ ]] || fail "E2E_TIMEOUT_SECONDS must be an integer"
(( timeout_seconds >= 10 && timeout_seconds <= 900 )) || \
  fail "E2E_TIMEOUT_SECONDS must be between 10 and 900"

local_port="${E2E_LOCAL_PORT:-18080}"
[[ "$local_port" =~ ^[0-9]+$ ]] || fail "E2E_LOCAL_PORT must be an integer"
(( local_port >= 1024 && local_port <= 65535 )) || \
  fail "E2E_LOCAL_PORT must be between 1024 and 65535"
forward_timeout="${E2E_FORWARD_TIMEOUT_SECONDS:-30}"
[[ "$forward_timeout" =~ ^[0-9]+$ ]] || fail "E2E_FORWARD_TIMEOUT_SECONDS must be an integer"
(( forward_timeout >= 1 && forward_timeout <= 60 )) || \
  fail "E2E_FORWARD_TIMEOUT_SECONDS must be between 1 and 60"
gateway_base="http://127.0.0.1:$local_port"

echo "Live E2E target: context=$resolved_context namespace=$E2E_NAMESPACE service=$E2E_GATEWAY_SERVICE:$E2E_GATEWAY_SERVICE_PORT via=$gateway_base"
echo "Actions: call the existing Gateway API; submit one Preview and one Export query; observe their Flink CR-backed lifecycle; cancel the Export query."
echo "Resources: query-scoped FlinkSessionJob/FlinkDeployment resources created by Gateway in namespace $E2E_NAMESPACE."
echo "Cleanup: best-effort cancellation of query IDs created by this script; no namespace, PVC, CRD, operator, or cluster-wide resource changes."

response_file="$(mktemp)"
port_forward_log="$(mktemp)"
created_queries=()
access_token=""
port_forward_pid=""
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
  if [[ -n "$port_forward_pid" ]] && kill -0 "$port_forward_pid" >/dev/null 2>&1; then
    kill "$port_forward_pid" >/dev/null 2>&1 || true
    wait "$port_forward_pid" >/dev/null 2>&1 || true
  fi
  rm -f "$response_file" "$port_forward_log"
}
trap cleanup EXIT

kubectl --context "$resolved_context" -n "$E2E_NAMESPACE" port-forward \
  --address 127.0.0.1 "service/$E2E_GATEWAY_SERVICE" \
  "$local_port:$E2E_GATEWAY_SERVICE_PORT" >"$port_forward_log" 2>&1 &
port_forward_pid=$!
forward_deadline=$((SECONDS + forward_timeout))
forward_ready=false
while (( SECONDS < forward_deadline )); do
  if ! kill -0 "$port_forward_pid" >/dev/null 2>&1; then
    wait "$port_forward_pid" >/dev/null 2>&1 || true
    fail "Gateway Service port-forward exited before readiness"
  fi
  if curl --silent --show-error --fail --max-time 2 \
      "$gateway_base/actuator/health/readiness" >/dev/null 2>&1; then
    forward_ready=true
    break
  fi
  sleep 1
done
if [[ "$forward_ready" != "true" ]]; then
  if ! kill -0 "$port_forward_pid" >/dev/null 2>&1; then
    wait "$port_forward_pid" >/dev/null 2>&1 || true
    fail "Gateway Service port-forward exited before readiness"
  fi
  fail "Gateway Service port-forward did not become healthy within $forward_timeout seconds"
fi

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
  /api/query-results/download*)
    download_path="$download_url"
    ;;
  http://*|https://*)
    download_authority_and_path="${download_url#*://}"
    download_path="/${download_authority_and_path#*/}"
    ;;
  *)
    fail "signed download URL has an unsupported form"
    ;;
esac
case "$download_path" in
  /api/query-results/download*) ;;
  *) fail "signed download URL does not target the Gateway result endpoint" ;;
esac
curl --silent --show-error --fail --max-time 30 -H "Authorization: Bearer $access_token" \
  "$gateway_base$download_path" >/dev/null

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

echo "Live Preview/Export/cancel flow completed for context=$resolved_context namespace=$E2E_NAMESPACE service=$E2E_GATEWAY_SERVICE:$E2E_GATEWAY_SERVICE_PORT"
