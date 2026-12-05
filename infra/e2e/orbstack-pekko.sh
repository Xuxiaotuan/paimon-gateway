#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=orbstack-pekko-probes.sh
source "$repo_root/infra/e2e/orbstack-pekko-probes.sh"
# shellcheck source=orbstack-pekko-download.sh
source "$repo_root/infra/e2e/orbstack-pekko-download.sh"
overlay="$repo_root/infra/k8s-overlays/orbstack-pekko"
namespace="paimon-gateway"
kube_context="orbstack"
gateway_runtime_root="$repo_root/gateway-api/target/task10-e2e-runtime-root"
gateway_jar="$repo_root/gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar"
gateway_image="paimon-gateway-api:orbstack-local"
gateway_url="http://127.0.0.1:18080"
response_file=""
download_file=""
port_forward_log=""
request_header_file=""
request_body_file=""
secret_manifest=""
download_curl_config=""
port_forward_pid=""
access_token=""
http_status=""
submitted_query_id=""
namespace_uid=""
orbstack_scope_verified=false

fail() {
  echo "$1" >&2
  exit 1
}

kube() {
  kubectl --context "$kube_context" "$@"
}

orbstack_scope_matches() {
  [[ "$orbstack_scope_verified" == "true" && -n "$namespace_uid" ]] || return 1
  local current_uid current_label
  current_uid="$(kube get namespace "$namespace" -o jsonpath='{.metadata.uid}' 2>/dev/null)" || return 1
  current_label="$(kube get namespace "$namespace" -o jsonpath='{.metadata.labels.paimon-gateway\.io/orbstack-managed}' 2>/dev/null)" || return 1
  [[ "$current_uid" == "$namespace_uid" && "$current_label" == "true" ]]
}

require_orbstack_scope() {
  orbstack_scope_matches || fail "OrbStack namespace ownership changed; refusing cluster mutation"
}

diagnostics() {
  echo "OrbStack E2E failed; preserving namespace $namespace for inspection." >&2
  kube -n "$namespace" get pods,job,pvc,svc -o wide >&2 || true
  kube -n "$namespace" get events --sort-by=.lastTimestamp | tail -n 80 >&2 || true
  for workload in postgresql gravitino pekko-query-server gateway-api gateway-web; do
    kube -n "$namespace" logs "deployment/$workload" --all-containers --tail=120 >&2 2>/dev/null || \
      kube -n "$namespace" logs "statefulset/$workload" --all-containers --tail=120 >&2 2>/dev/null || true
  done
  kube -n "$namespace" logs job/paimon-fixture --tail=120 >&2 2>/dev/null || true
}

cleanup() {
  local exit_code=$?
  trap - EXIT INT TERM
  if [[ -n "$port_forward_pid" ]]; then
    kill "$port_forward_pid" >/dev/null 2>&1 || true
    wait "$port_forward_pid" >/dev/null 2>&1 || true
  fi
  if orbstack_scope_matches; then
    kube -n "$namespace" delete pod -l paimon-gateway.io/orbstack-probe=true \
      --ignore-not-found --wait=false >/dev/null 2>&1 || true
    (( exit_code == 0 )) || diagnostics
  else
    echo "Skipping cluster cleanup: OrbStack namespace ownership is not verified." >&2
  fi
  local temporary_file
  for temporary_file in "$response_file" "$download_file" "$port_forward_log" \
    "$request_header_file" "$request_body_file" "$secret_manifest" "$download_curl_config"; do
    [[ -z "$temporary_file" ]] || rm -f "$temporary_file"
  done
  exit "$exit_code"
}

for command in base64 curl docker javac jq kubectl mvn openssl sbt shasum; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

[[ "$(kubectl config current-context)" == "$kube_context" ]] || \
  fail "refusing to deploy outside the $kube_context context"
[[ "$(kube get node orbstack -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" == "True" ]] || \
  fail "OrbStack Kubernetes node is not Ready"

if kube get namespace "$namespace" >/dev/null 2>&1; then
  [[ "$(kube get namespace "$namespace" -o jsonpath='{.metadata.labels.paimon-gateway\.io/orbstack-managed}')" == "true" ]] || \
    fail "namespace $namespace exists without the OrbStack ownership label"
else
  kube create namespace "$namespace" >/dev/null
  kube label namespace "$namespace" paimon-gateway.io/orbstack-managed=true >/dev/null
fi
namespace_uid="$(kube get namespace "$namespace" -o jsonpath='{.metadata.uid}')"
[[ -n "$namespace_uid" ]] || fail "namespace $namespace has no UID"
orbstack_scope_verified=true
require_orbstack_scope

response_file="$(mktemp)"
download_file="$(mktemp)"
port_forward_log="$(mktemp)"
request_header_file="$(mktemp)"
request_body_file="$(mktemp)"
secret_manifest="$(mktemp)"
download_curl_config="$(mktemp)"
chmod 600 "$response_file" "$download_file" "$port_forward_log" \
  "$request_header_file" "$request_body_file" "$secret_manifest" "$download_curl_config"
trap cleanup EXIT INT TERM

if [[ -x /usr/libexec/java_home ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi
java_version="$(java -version 2>&1 | head -n 1)"
[[ "$java_version" == *'17.'* ]] || fail "Java 17 is required, found: $java_version"

echo "Building current Gateway and Pekko runtime images for OrbStack."
mvn -o -B -ntp -f "$repo_root/gateway-api/pom.xml" -DskipTests clean package
test -f "$gateway_jar" || fail "Gateway build did not produce $gateway_jar"
if [[ -d "$gateway_runtime_root" ]]; then
  find "$gateway_runtime_root" -depth -delete
fi
mkdir -p "$gateway_runtime_root/app/health" "$gateway_runtime_root/results"
cp "$gateway_jar" "$gateway_runtime_root/app/gateway-api.jar"
javac -d "$gateway_runtime_root/app/health" "$repo_root/infra/e2e/GatewayHealthProbe.java"
: >"$gateway_runtime_root/results/.orbstack-volume-owner"
gateway_jar_sha256="$(shasum -a 256 "$gateway_jar" | awk '{print $1}')"
docker build --load -f "$repo_root/infra/e2e/gateway-runtime.Dockerfile" \
  --build-arg "GATEWAY_E2E_JAR_SHA256=$gateway_jar_sha256" \
  -t "$gateway_image" "$repo_root" >/dev/null
[[ "$(docker image inspect --format '{{index .Config.Labels "task10.gateway.jar-sha256"}}' "$gateway_image")" == "$gateway_jar_sha256" ]] || \
  fail "OrbStack Gateway image label does not match the current JAR"

(cd "$repo_root/pekko-query-server" && sbt -batch assembly verifyAssemblyContents)
docker build --load --target fixture -t paimon-pekko-fixture:1.0.0 \
  -f "$repo_root/pekko-query-server/Dockerfile" "$repo_root" >/dev/null
docker build --load --target runtime -t paimon-pekko-query-server:1.0.0 \
  -f "$repo_root/pekko-query-server/Dockerfile" "$repo_root" >/dev/null
for image in "$gateway_image" paimon-gateway-web:1.0.0 paimon-pekko-query-server:1.0.0 \
  paimon-pekko-fixture:1.0.0 paimon-gravitino:1.2.0 postgres:16.10-alpine3.22; do
  docker image inspect "$image" >/dev/null 2>&1 || fail "missing local image: $image"
done

if kube -n "$namespace" get secret paimon-gateway-secrets >/dev/null 2>&1; then
  bootstrap_password="$(kube -n "$namespace" get secret paimon-gateway-secrets -o json | \
    jq -r '.data["bootstrap-password"]' | base64 -D)"
else
  postgres_password="$(openssl rand -hex 24)"
  jwt_secret="$(openssl rand -hex 32)"
  job_token_secret="$(openssl rand -hex 32)"
  result_signing_secret="$(openssl rand -hex 32)"
  bootstrap_password="$(openssl rand -hex 24)"
  printf '%s\n' \
    'apiVersion: v1' \
    'kind: Se''cret' \
    'metadata:' \
    '  name: paimon-gateway-secrets' \
    "  namespace: $namespace" \
    'type: Opaque' \
    'stringData:' \
    "  postgres-password: $postgres_password" \
    "  jwt-secret: $jwt_secret" \
    "  job-token-secret: $job_token_secret" \
    "  result-signing-secret: $result_signing_secret" \
    "  bootstrap-password: $bootstrap_password" \
    '  pekko-service-token: task-10-compose-test-token' >"$secret_manifest"
  require_orbstack_scope
  kube apply -f "$secret_manifest" >/dev/null
  : >"$secret_manifest"
fi

echo "Applying the Pekko-only OrbStack overlay."
require_orbstack_scope
retained_fixture=false
if kube -n "$namespace" get job paimon-fixture >/dev/null 2>&1; then
  [[ -z "$(kube -n "$namespace" get job paimon-fixture -o jsonpath='{.status.active}')" ]] || \
    fail "existing Paimon fixture Job is still active; refusing a concurrent run"
  [[ "$(kube -n "$namespace" get job paimon-fixture -o jsonpath='{.status.succeeded}')" != "1" ]] || \
    retained_fixture=true
  kube -n "$namespace" delete job paimon-fixture --wait=true >/dev/null
fi
if kube -n "$namespace" get job gravitino-bootstrap >/dev/null 2>&1; then
  [[ -z "$(kube -n "$namespace" get job gravitino-bootstrap -o jsonpath='{.status.active}')" ]] || \
    fail "existing Gravitino bootstrap Job is still active; refusing a concurrent run"
  kube -n "$namespace" delete job gravitino-bootstrap --wait=true >/dev/null
fi
kube apply -k "$overlay" >/dev/null
kube -n "$namespace" rollout restart deployment/gateway-api deployment/gateway-web \
  deployment/gravitino deployment/pekko-query-server >/dev/null

kube -n "$namespace" wait --for=condition=complete job/paimon-fixture --timeout=240s
fixture_log="$(kube -n "$namespace" logs job/paimon-fixture)"
if [[ "$retained_fixture" == "true" ]]; then
  grep -q 'fixture marker valid; existing warehouse unchanged' <<<"$fixture_log" || \
    fail "retained Paimon fixture did not revalidate the existing warehouse"
else
  grep -Eq 'fixture validation passed|fixture marker valid; existing warehouse unchanged' <<<"$fixture_log" || \
    fail "Paimon fixture did not report validated data"
fi
fixture_image_id="$(docker image inspect --format '{{.Id}}' paimon-pekko-fixture:1.0.0)"
fixture_job_uid="$(kube -n "$namespace" get job paimon-fixture -o jsonpath='{.metadata.uid}')"
fixture_pod_image_id="$(kube -n "$namespace" get pods -l job-name=paimon-fixture -o json | \
  jq -er --arg uid "$fixture_job_uid" '
    .items | map(select(any(.metadata.ownerReferences[]?; .uid == $uid))) |
    select(length == 1) | .[0].status.containerStatuses[0].imageID |
    sub("^docker-pullable://"; "") | sub("^docker://"; "")')"
[[ "$fixture_pod_image_id" == "$fixture_image_id" ]] || \
  fail "fixture Pod did not run the image built by this invocation"
kube -n "$namespace" wait --for=condition=complete job/gravitino-bootstrap --timeout=300s
grep -q 'Gravitino metadata ready: default.local.default (records, wide_records)' \
  < <(kube -n "$namespace" logs job/gravitino-bootstrap) || \
  fail "Gravitino bootstrap did not validate the Paimon fixture metadata"
kube -n "$namespace" rollout status statefulset/postgresql --timeout=240s
for deployment in gravitino pekko-query-server gateway-api gateway-web; do
  kube -n "$namespace" rollout status "deployment/$deployment" --timeout=300s
done

start_port_forward() {
  [[ -z "$port_forward_pid" ]] || fail "port-forward already running"
  kube -n "$namespace" port-forward --address 127.0.0.1 service/gateway-web 18080:8080 \
    >"$port_forward_log" 2>&1 &
  port_forward_pid=$!
  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    if curl --silent --fail --max-time 2 "$gateway_url/healthz" >/dev/null 2>&1; then
      return 0
    fi
    kill -0 "$port_forward_pid" >/dev/null 2>&1 || {
      cat "$port_forward_log" >&2
      fail "gateway-web port-forward exited"
    }
    sleep 0.5
  done
  cat "$port_forward_log" >&2
  fail "gateway-web port-forward did not become ready"
}

stop_port_forward() {
  if [[ -n "$port_forward_pid" ]]; then
    kill "$port_forward_pid" >/dev/null 2>&1 || true
    wait "$port_forward_pid" >/dev/null 2>&1 || true
    port_forward_pid=""
  fi
}

gateway_request() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local idempotency_key="${4:-}"
  local extra_header="${5:-}"
  printf '%s\n' 'Accept: application/json' >"$request_header_file"
  [[ -z "$access_token" ]] || printf 'Authorization: Bearer %s\n' "$access_token" >>"$request_header_file"
  [[ -z "$body" ]] || printf '%s\n' 'Content-Type: application/json' >>"$request_header_file"
  [[ -z "$idempotency_key" ]] || printf 'Idempotency-Key: %s\n' "$idempotency_key" >>"$request_header_file"
  [[ -z "$extra_header" ]] || printf '%s\n' "$extra_header" >>"$request_header_file"
  local args=(--silent --show-error --max-time 30 --output - --write-out $'\n%{http_code}'
    -X "$method" --header "@$request_header_file")
  if [[ -n "$body" ]]; then
    printf '%s' "$body" >"$request_body_file"
    args+=(--data-binary "@$request_body_file")
  else
    : >"$request_body_file"
  fi
  local raw
  raw="$(curl "${args[@]}" "$gateway_url$path")"
  http_status="${raw##*$'\n'}"
  printf '%s' "${raw%$'\n'*}" >"$response_file"
}

login() {
  local login_body
  login_body="$(printf '{"username":"acceptance-user","password":"%s"}' "$bootstrap_password")"
  access_token=""
  gateway_request POST /api/auth/login "$login_body"
  [[ "$http_status" == "200" ]] || fail "login returned HTTP $http_status: $(<"$response_file")"
  access_token="$(jq -er '.accessToken | select(type == "string" and length > 0)' "$response_file")"
}

ensure_policy() {
  local table="$1"
  gateway_request GET /api/policies
  [[ "$http_status" == "200" ]] || fail "policy list returned HTTP $http_status"
  if jq -e --arg table "local.default.$table" \
    'any(.[]; .qualifiedTable == $table and .previewAllowed == true)' "$response_file" >/dev/null; then
    return 0
  fi
  local policy_body='{"previewAllowed":true,"exportAllowed":true,"requiresPartitionPredicate":false,"partitionKeys":[]}'
  gateway_request PUT "/api/policies/local/default/$table" "$policy_body" "" 'If-Match: 0'
  [[ "$http_status" == "200" ]] || fail "$table policy returned HTTP $http_status: $(<"$response_file")"
}

submit_preview() {
  local key="$1"
  local sql="$2"
  local body
  body="$(jq -nc --arg sql "$sql" '{intent:"PREVIEW",catalog:"local",schema:"default",sql:$sql,exportFormat:"CSV"}')"
  gateway_request POST /api/queries "$body" "$key"
  [[ "$http_status" == "202" ]] || fail "PREVIEW returned HTTP $http_status: $(<"$response_file")"
  submitted_query_id="$(jq -er '.queryId' "$response_file")"
}

wait_for_status() {
  local query_id="$1"
  local expected="$2"
  local timeout_seconds="${3:-120}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    gateway_request GET "/api/queries/$query_id/status"
    [[ "$http_status" == "200" ]] || fail "status returned HTTP $http_status for $query_id"
    local status
    status="$(jq -er '.status' "$response_file")"
    [[ "$status" == "$expected" ]] && return 0
    case "$status" in
      REJECTED|FINISHED|FAILED|CANCELLED|TIMEOUT|CLEANED)
        fail "query $query_id reached $status while waiting for $expected"
        ;;
    esac
    sleep 0.2
  done
  fail "query $query_id did not reach $expected"
}

wait_for_terminal() {
  local query_id="$1"
  local timeout_seconds="${2:-120}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    gateway_request GET "/api/queries/$query_id/status"
    [[ "$http_status" == "200" ]] || fail "status returned HTTP $http_status for $query_id"
    local status
    status="$(jq -er '.status' "$response_file")"
    case "$status" in
      REJECTED|FINISHED|FAILED|CANCELLED|TIMEOUT|CLEANED)
        printf '%s\n' "$status"
        return 0
        ;;
    esac
    sleep 0.2
  done
  fail "query $query_id did not reach a terminal status"
}

download_and_verify() {
  local query_id="$1"
  gateway_request GET "/api/queries/$query_id/download"
  [[ "$http_status" == "200" ]] || fail "download grant returned HTTP $http_status"
  local download_url download_path
  download_url="$(jq -er '.downloadUrl' "$response_file")"
  case "$download_url" in
    /api/query-results/download*) download_path="$download_url" ;;
    http://*|https://*) download_path="/${download_url#*://*/}" ;;
    *) fail "unsupported download URL: $download_url" ;;
  esac
  orbstack_download_with_protected_config \
    "$download_curl_config" "$gateway_url$download_path" "$access_token" "$download_file"
  jq -e '.columns == ["id", "name"] and .types == ["INT NOT NULL", "STRING"] and
    .rows == [[2, "beta"], [3, "gamma"]] and .truncated == false' "$download_file" >/dev/null || \
    fail "downloaded JSON did not match the Paimon fixture"
}

assert_no_result_artifacts() {
  local query_id="$1"
  local result_directory="/results/queries/task-10-e2e/$query_id/0"
  kube -n "$namespace" exec deployment/gateway-api -- env \
    RESULT_DIRECTORY="$result_directory" sh -c "$ORBSTACK_RESULT_PROBE"
}

current_pekko_pod() {
  kube -n "$namespace" get pods -l app.kubernetes.io/name=pekko-query-server \
    --field-selector=status.phase=Running -o json | jq -er '.items | select(length == 1) | .[0].metadata.name'
}

wait_for_replacement_pod() {
  local app_name="$1"
  local old_pod="$2"
  local deadline=$((SECONDS + 300))
  local replacement pods
  while (( SECONDS < deadline )); do
    pods="$(kube -n "$namespace" get pods -l "app.kubernetes.io/name=$app_name" -o json)"
    if replacement="$(jq -er --arg old "$old_pod" '
      .items |
      map(select(
        .metadata.name != $old and
        .metadata.deletionTimestamp == null and
        .status.phase == "Running" and
        (.status.containerStatuses | length == 1) and
        all(.status.containerStatuses[]; .ready == true))) |
      select(length == 1) | .[0].metadata.name
    ' <<<"$pods")"; then
      printf '%s\n' "$replacement"
      return 0
    fi
    sleep 0.5
  done
  fail "$app_name did not produce one ready replacement for $old_pod"
}

assert_pekko_pod_ready() {
  local pod="$1"
  kube -n "$namespace" get pod "$pod" -o json | jq -e '
    .metadata.deletionTimestamp == null and
    .status.phase == "Running" and
    (.status.containerStatuses | length == 1) and
    all(.status.containerStatuses[]; .ready == true)
  ' >/dev/null || fail "Pekko pod is not running and ready: $pod"
  kube -n "$namespace" exec "$pod" -- java -cp /app/health PekkoHealthProbe >/dev/null || \
    fail "Pekko pod health probe failed: $pod"
}

pekko_pod_identity() {
  local pod="$1"
  assert_pekko_pod_ready "$pod"
  kube -n "$namespace" get pod "$pod" -o json | jq -er '
    [.metadata.uid, .status.containerStatuses[0].containerID,
     (.status.containerStatuses[0].restartCount | tostring)] | @tsv
  '
}

probe_marker() {
  local pod="$1"
  local query_id="$2"
  local state
  local marker_path="/tmp/paimon-query-e2e/${query_id}-1.active"
  if ! state="$(kube -n "$namespace" exec "$pod" -- env \
    MARKER_PATH="$marker_path" sh -c "$ORBSTACK_MARKER_PROBE")"; then
    fail "marker probe failed for $pod/$query_id"
  fi
  validate_orbstack_marker_state "$state" || \
    fail "unexpected marker probe response for $pod/$query_id: $state"
}

wait_for_marker() {
  local pod="$1"
  local query_id="$2"
  local expected="$3"
  local deadline=$((SECONDS + 45))
  while (( SECONDS < deadline )); do
    [[ "$(probe_marker "$pod" "$query_id")" == "$expected" ]] && return 0
    sleep 0.2
  done
  fail "query marker for $query_id did not become $expected"
}

postgres_scalar() {
  local sql="$1"
  kube -n "$namespace" exec statefulset/postgresql -- psql \
    --username paimon_gateway --dbname paimon_gateway --tuples-only --no-align --command "$sql"
}

wait_pod_terminal() {
  local pod="$1"
  local deadline=$((SECONDS + 60))
  while (( SECONDS < deadline )); do
    local phase
    phase="$(kube -n "$namespace" get pod "$pod" -o jsonpath='{.status.phase}')"
    case "$phase" in
      Succeeded|Failed) printf '%s\n' "$phase"; return 0 ;;
    esac
    sleep 0.5
  done
  fail "pod $pod did not terminate"
}

run_allowed_network_probe() {
  local phase_name="$1"
  local max_attempts=3
  local attempt pod phase
  require_orbstack_scope
  for ((attempt = 1; attempt <= max_attempts; attempt++)); do
    pod="orbstack-policy-allowed-$phase_name-$attempt"
    kube -n "$namespace" run "$pod" --restart=Never \
      --image=postgres:16.10-alpine3.22 \
      --labels=paimon-gateway.io/network-probe=allowed,paimon-gateway.io/orbstack-probe=true \
      --command -- sh -c "wget -T 10 -qO- http://$pekko_service_ip:8091/health/live" >/dev/null
    phase="$(wait_pod_terminal "$pod")"
    if [[ "$phase" == "Succeeded" ]]; then
      kube -n "$namespace" delete pod "$pod" --wait=false >/dev/null
      return 0
    fi
    echo "allowed NetworkPolicy probe attempt $attempt/$max_attempts failed:" >&2
    kube -n "$namespace" logs "$pod" >&2 || true
    kube -n "$namespace" delete pod "$pod" --wait=false >/dev/null
  done
  return 1
}

run_denied_network_probe() {
  local pod="orbstack-policy-denied"
  require_orbstack_scope
  kube -n "$namespace" run "$pod" --restart=Never \
    --image=postgres:16.10-alpine3.22 \
    --labels=paimon-gateway.io/orbstack-probe=true \
    --command -- sh -c "$ORBSTACK_DENIED_NETWORK_PROBE" \
      sh "http://$pekko_service_ip:8091/health/live" >/dev/null
  [[ "$(wait_pod_terminal "$pod")" == "Succeeded" ]] || return 1
  kube -n "$namespace" logs "$pod" | grep -Eq '^network-policy-blocked:(connection-refused|timeout)$'
}

start_port_forward
login
ensure_policy records
ensure_policy wide_records
run_id="$(date +%s)-$$"

submit_preview "orbstack-preview-$run_id" 'SELECT id, name FROM records WHERE id >= 2 LIMIT 2'
preview_id="$submitted_query_id"
[[ "$(wait_for_terminal "$preview_id")" == "FINISHED" ]] || fail "supported PREVIEW did not finish"
download_and_verify "$preview_id"
echo "orbstack_supported_preview=FINISHED"

submit_preview "orbstack-join-$run_id" 'SELECT a.id FROM records a JOIN records b ON a.id = b.id'
join_id="$submitted_query_id"
[[ "$(wait_for_terminal "$join_id")" == "FAILED" ]] || fail "JOIN was not rejected"
gateway_request GET "/api/queries/$join_id/status"
[[ "$http_status" == "200" && "$(jq -er '.failureCode' "$response_file")" == "FAILED" ]] || \
  fail "JOIN did not expose the expected public failure contract"
assert_no_result_artifacts "$join_id"
echo "orbstack_join_rejection=FAILED"

submit_preview "orbstack-cancel-$run_id" 'SELECT id FROM wide_records'
cancel_id="$submitted_query_id"
wait_for_status "$cancel_id" RUNNING
cancel_pod="$(current_pekko_pod)"
wait_for_marker "$cancel_pod" "$cancel_id" present
cancel_pod_identity="$(pekko_pod_identity "$cancel_pod")"
gateway_request POST "/api/queries/$cancel_id/cancel"
[[ "$http_status" == "202" ]] || fail "cancel returned HTTP $http_status"
[[ "$(wait_for_terminal "$cancel_id")" == "CANCELLED" ]] || fail "query was not cancelled"
[[ "$(current_pekko_pod)" == "$cancel_pod" ]] || fail "Pekko pod changed during cancellation"
wait_for_marker "$cancel_pod" "$cancel_id" absent
[[ "$(pekko_pod_identity "$cancel_pod")" == "$cancel_pod_identity" ]] || \
  fail "Pekko container identity or restart count changed during cancellation"
assert_no_result_artifacts "$cancel_id"
echo "orbstack_active_cancel=CANCELLED"

submit_preview "orbstack-restart-$run_id" 'SELECT id FROM wide_records'
restart_id="$submitted_query_id"
wait_for_status "$restart_id" RUNNING
restart_attempt="$(jq -er '.attempt' "$response_file")"
restart_pod="$(current_pekko_pod)"
wait_for_marker "$restart_pod" "$restart_id" present
database_stop_boundary="$(postgres_scalar 'SELECT CURRENT_TIMESTAMP;')"
echo "Force-deleting only $namespace/$restart_pod to verify failure recovery; the Deployment recreates it."
require_orbstack_scope
kube -n "$namespace" delete pod "$restart_pod" --grace-period=0 --force --wait=false >/dev/null
kube -n "$namespace" wait --for=delete "pod/$restart_pod" --timeout=60s >/dev/null
[[ "$(wait_for_terminal "$restart_id")" == "FAILED" ]] || fail "Pekko pod loss did not fail the active query"
failure_transition_count="$(postgres_scalar "
  SELECT count(*)
  FROM query_job_transition_event event
  JOIN query_job job USING (query_id, attempt)
  WHERE event.query_id = '$restart_id'::uuid
    AND event.attempt = $restart_attempt
    AND event.from_status = 'RUNNING'
    AND event.to_status = 'FAILED'
    AND job.execution_backend = 'PEKKO'
    AND event.created_at >= '$database_stop_boundary'::timestamptz;")"
[[ "${failure_transition_count//[[:space:]]/}" == "1" ]] || fail "missing causal RUNNING->FAILED transition"
assert_no_result_artifacts "$restart_id"
new_pekko_pod="$(wait_for_replacement_pod pekko-query-server "$restart_pod")"
[[ "$new_pekko_pod" != "$restart_pod" ]] || fail "Pekko pod was not replaced"

submit_preview "orbstack-after-pekko-restart-$run_id" 'SELECT id, name FROM records WHERE id >= 2 LIMIT 2'
after_restart_id="$submitted_query_id"
[[ "$(wait_for_terminal "$after_restart_id")" == "FINISHED" ]] || fail "Pekko did not query after restart"
download_and_verify "$after_restart_id"
echo "orbstack_pekko_restart=RECOVERED"

old_gateway_pod="$(kube -n "$namespace" get pods -l app.kubernetes.io/name=gateway-api \
  -o json | jq -er '.items | select(length == 1) | .[0].metadata.name')"
stop_port_forward
echo "Force-deleting only $namespace/$old_gateway_pod to verify PostgreSQL and result-PVC persistence."
require_orbstack_scope
kube -n "$namespace" delete pod "$old_gateway_pod" --grace-period=0 --force --wait=false >/dev/null
kube -n "$namespace" wait --for=delete "pod/$old_gateway_pod" --timeout=60s >/dev/null
new_gateway_pod="$(wait_for_replacement_pod gateway-api "$old_gateway_pod")"
[[ "$new_gateway_pod" != "$old_gateway_pod" ]] || fail "Gateway pod was not replaced"
start_port_forward
login
gateway_request GET "/api/queries/$preview_id/status"
[[ "$http_status" == "200" && "$(jq -er '.status' "$response_file")" == "FINISHED" ]] || \
  fail "finished query state did not survive Gateway restart"
download_and_verify "$preview_id"
echo "orbstack_gateway_restart=PERSISTED"

pekko_service_ip="$(kube -n "$namespace" get service pekko-query-server -o jsonpath='{.spec.clusterIP}')"
run_allowed_network_probe before || fail "allowed NetworkPolicy pre-probe could not reach Pekko after bounded retries"
run_denied_network_probe || fail "unlabelled NetworkPolicy probe was not demonstrably blocked"
run_allowed_network_probe after || fail "allowed NetworkPolicy post-probe could not reach Pekko after bounded retries"
echo "orbstack_network_policy=ENFORCED"

echo "OrbStack Pekko-only Kubernetes E2E passed"
echo "gateway_jar_sha256=$gateway_jar_sha256"
echo "namespace=$namespace retained=true"
