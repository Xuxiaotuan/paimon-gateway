#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$repo_root/infra/docker-compose.yml"
runtime_compose_file="$repo_root/infra/e2e/pekko-preview-runtime.compose.yml"
gateway_runtime_root="$repo_root/gateway-api/target/task10-e2e-runtime-root"
gateway_jar="$repo_root/gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar"
# shellcheck source=infra/e2e/pekko-preview-helpers.sh
source "$repo_root/infra/e2e/pekko-preview-helpers.sh"
env_file="$(mktemp)"
response_file="$(mktemp)"
download_file="$(mktemp)"
project="paimon-pekko-e2e-$$"
gateway_image="${project}-gateway-api:task10-e2e-runtime"
access_token=""
created_queries=()
compose=(docker compose --env-file "$env_file" -f "$compose_file" -f "$runtime_compose_file" -p "$project")

fail() {
  echo "$1" >&2
  exit 1
}

cleanup() {
  local exit_code=$?
  local query_id
  trap - EXIT INT TERM
  if (( exit_code != 0 )); then
    echo "E2E failed; preserving Compose state and service logs before cleanup." >&2
    "${compose[@]}" ps --all >&2 || true
    "${compose[@]}" logs --no-color >&2 || true
  fi
  if [[ -n "$access_token" ]]; then
    for query_id in "${created_queries[@]:-}"; do
      [[ -n "$query_id" ]] || continue
      "${compose[@]}" exec -T gateway-api curl --silent --max-time 5 \
        -X POST -H "Authorization: Bearer $access_token" \
        "http://127.0.0.1:8080/api/queries/$query_id/cancel" >/dev/null 2>&1 || true
    done
  fi
  "${compose[@]}" down --volumes --remove-orphans --timeout 10 >/dev/null 2>&1 || true
  docker image rm "$gateway_image" >/dev/null 2>&1 || true
  if [[ -d "$gateway_runtime_root" ]]; then
    find "$gateway_runtime_root" -depth -delete
  fi
  rm -f "$env_file" "$response_file" "$download_file"
  exit "$exit_code"
}
trap cleanup EXIT INT TERM

for command in docker jq mvn javac shasum sbt; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done
docker compose version >/dev/null 2>&1 || fail "Docker Compose v2 is required"
test -f "$repo_root/pekko-query-server/Dockerfile" || fail "missing Pekko query-service Dockerfile"

if [[ -x /usr/libexec/java_home ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi
java_version="$(java -version 2>&1 | head -n 1)"
[[ "$java_version" == *'17.'* ]] || fail "Java 17 is required, found: $java_version"
command -v sbt >/dev/null 2>&1 || fail "sbt is required to build the query-service assembly"

echo "Building the current Gateway JAR on host JDK 17 from the existing Maven cache."
mvn -o -B -ntp -f "$repo_root/gateway-api/pom.xml" -DskipTests clean package
test -f "$gateway_jar" || fail "host Maven build did not produce the current Gateway JAR"
mkdir -p "$gateway_runtime_root/app/health" "$gateway_runtime_root/results"
cp "$gateway_jar" "$gateway_runtime_root/app/gateway-api.jar"
javac -d "$gateway_runtime_root/app/health" "$repo_root/infra/e2e/GatewayHealthProbe.java"
: >"$gateway_runtime_root/results/.task10-volume-owner"
gateway_jar_sha256="$(shasum -a 256 "$gateway_jar" | awk '{print $1}')"

(cd "$repo_root/pekko-query-server" && sbt -batch assembly verifyAssemblyContents)

cat >"$env_file" <<EOF
COMPOSE_PROJECT_NAME=$project
TASK10_REPO_ROOT=$repo_root
GATEWAY_E2E_JAR_SHA256=$gateway_jar_sha256
WEB_PORT=8080
POSTGRES_DB=paimon_gateway
POSTGRES_USER=paimon_gateway
POSTGRES_PASSWORD=task-10-postgres-password
GATEWAY_AUTH_JWT_SECRET=task-10-jwt-secret-with-at-least-32-bytes
GATEWAY_JOB_TOKEN_SECRET=task-10-job-token-secret-with-at-least-32-bytes
RESULT_ACCESS_SIGNING_SECRET=task-10-result-secret-with-at-least-32-bytes
GATEWAY_AUTH_BOOTSTRAP_USERNAME=acceptance-user
GATEWAY_AUTH_BOOTSTRAP_PASSWORD=task-10-bootstrap-password
GATEWAY_AUTH_BOOTSTRAP_TENANT_ID=task-10-e2e
GATEWAY_AUTH_BOOTSTRAP_REQUESTER_ID=requester-a
GATEWAY_PREVIEW_BACKEND=pekko
PEKKO_ENABLED=true
PEKKO_QUERY_SERVICE_TOKEN=task-10-compose-test-token
PEKKO_QUERY_E2E_READ_HOOK_ENABLED=true
PEKKO_QUERY_E2E_READ_HOOK_CONFIRMATION=task-10-e2e-slow-read-only
EOF

wait_for_health() {
  local service="$1"
  local timeout_seconds="${2:-120}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    local container_id health
    container_id="$("${compose[@]}" ps -q "$service")"
    health=""
    if [[ -n "$container_id" ]]; then
      health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container_id")"
    fi
    [[ "$health" == "healthy" ]] && return 0
    "${compose[@]}" ps "$service" | grep -q 'Exit' && fail "$service exited before becoming healthy"
    sleep 1
  done
  "${compose[@]}" logs --no-color "$service" >&2 || true
  fail "$service did not become healthy within ${timeout_seconds}s"
}

echo "Building isolated no-Flink Pekko PREVIEW stack ($project)."
"${compose[@]}" build --no-cache gateway-api
gateway_image_jar_sha256="$(docker image inspect --format '{{index .Config.Labels "task10.gateway.jar-sha256"}}' "$gateway_image")"
[[ "$gateway_image_jar_sha256" == "$gateway_jar_sha256" ]] || \
  fail "runtime Gateway image was not built from the current host JAR"
gateway_image_id="$(docker image inspect --format '{{.Id}}' "$gateway_image")"
echo "gateway_host_jar_sha256=$gateway_jar_sha256 gateway_runtime_image_id=$gateway_image_id"
"${compose[@]}" build paimon-fixture pekko-query-server
"${compose[@]}" up -d postgresql
wait_for_health postgresql 60
"${compose[@]}" up --no-deps paimon-fixture
"${compose[@]}" up -d --no-deps pekko-query-server
wait_for_health pekko-query-server 120
signal_directory_state="$("${compose[@]}" exec -T pekko-query-server sh -c '
  set -eu
  mkdir -p /tmp/paimon-query-e2e
  test -d /tmp/paimon-query-e2e
  test -r /tmp/paimon-query-e2e
  test -w /tmp/paimon-query-e2e
  test -x /tmp/paimon-query-e2e
  printf "%s\n" ready
')"
[[ "$signal_directory_state" == "ready" ]] || fail "query-service marker directory initialization returned invalid output"
"${compose[@]}" up -d --no-deps gateway-api
wait_for_health gateway-api 240

gateway_request() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local idempotency_key="${4:-}"
  local extra_header="${5:-}"
  local args=(--silent --show-error --max-time 30 --output - --write-out $'\n%{http_code}'
    -X "$method" -H 'Accept: application/json')
  [[ -z "$access_token" ]] || args+=(-H "Authorization: Bearer $access_token")
  [[ -z "$body" ]] || args+=(-H 'Content-Type: application/json' --data "$body")
  [[ -z "$idempotency_key" ]] || args+=(-H "Idempotency-Key: $idempotency_key")
  [[ -z "$extra_header" ]] || args+=(-H "$extra_header")
  local raw
  raw="$("${compose[@]}" exec -T gateway-api curl "${args[@]}" "http://127.0.0.1:8080$path")"
  http_status="${raw##*$'\n'}"
  printf '%s' "${raw%$'\n'*}" >"$response_file"
}

postgres_scalar() {
  local sql="$1"
  "${compose[@]}" exec -T postgresql psql \
    --username paimon_gateway --dbname paimon_gateway --tuples-only --no-align \
    --command "$sql" | tr -d '[:space:]'
}

login_body='{"username":"acceptance-user","password":"task-10-bootstrap-password"}'
gateway_request POST /api/auth/login "$login_body"
[[ "$http_status" == "200" ]] || fail "login returned HTTP $http_status"
access_token="$(jq -er '.accessToken | select(type == "string" and length > 0)' "$response_file")"

policy_body='{"previewAllowed":true,"exportAllowed":true,"requiresPartitionPredicate":false,"partitionKeys":[]}'
gateway_request PUT /api/policies/local/default/records "$policy_body" "" 'If-Match: 0'
[[ "$http_status" == "200" ]] || fail "records policy returned HTTP $http_status"
gateway_request PUT /api/policies/local/default/wide_records "$policy_body" "" 'If-Match: 0'
[[ "$http_status" == "200" ]] || fail "wide_records policy returned HTTP $http_status"

submit_preview() {
  local key="$1"
  local sql="$2"
  local body
  body="$(jq -nc --arg sql "$sql" '{intent:"PREVIEW",catalog:"local",schema:"default",sql:$sql,exportFormat:"CSV"}')"
  gateway_request POST /api/queries "$body" "$key"
  [[ "$http_status" == "202" ]] || fail "PREVIEW submission returned HTTP $http_status: $(<"$response_file")"
  local query_id
  query_id="$(jq -er '.queryId' "$response_file")"
  submitted_query_id="$query_id"
}

wait_for_status() {
  local query_id="$1"
  local expected="$2"
  local timeout_seconds="${3:-90}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    gateway_request GET "/api/queries/$query_id/status"
    [[ "$http_status" == "200" ]] || fail "status request for $query_id returned HTTP $http_status"
    local status
    status="$(jq -er '.status' "$response_file")"
    [[ "$status" == "$expected" ]] && return 0
    case "$status" in
      REJECTED|FINISHED|FAILED|CANCELLED|TIMEOUT|CLEANED)
        fail "query $query_id reached $status while waiting for $expected"
        ;;
    esac
    sleep 0.1
  done
  fail "query $query_id did not reach $expected within ${timeout_seconds}s"
}

wait_for_terminal() {
  local query_id="$1"
  local timeout_seconds="${2:-90}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    gateway_request GET "/api/queries/$query_id/status"
    [[ "$http_status" == "200" ]] || fail "status request for $query_id returned HTTP $http_status"
    local status
    status="$(jq -er '.status' "$response_file")"
    case "$status" in
      REJECTED|FINISHED|FAILED|CANCELLED|TIMEOUT|CLEANED)
        printf '%s\n' "$status"
        return 0
        ;;
    esac
    sleep 0.1
  done
  fail "query $query_id did not reach a terminal status within ${timeout_seconds}s"
}

assert_no_result_artifacts() {
  local query_id="$1"
  local state
  if ! state="$(remote_result_artifact_state "$query_id")"; then
    fail "result artifact probe failed for query $query_id"
  fi
  [[ "$state" == "absent" ]] || \
    fail "query $query_id left result artifacts: ${state#*$'\n'}"
}

wait_for_remote_active() {
  local query_id="$1"
  local timeout_seconds="${2:-30}"
  local marker="/tmp/paimon-query-e2e/${query_id}-1.active"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    local state
    if ! state="$(remote_marker_state "$marker")"; then
      fail "remote active-marker probe failed for query $query_id"
    fi
    case "$state" in
      present) return 0 ;;
      absent) sleep 0.1 ;;
      *) fail "remote active-marker probe returned invalid state for query $query_id: $state" ;;
    esac
  done
  fail "remote query $query_id never published its active Paimon-read signal"
}

wait_for_remote_inactive() {
  local query_id="$1"
  local timeout_seconds="${2:-30}"
  local marker="/tmp/paimon-query-e2e/${query_id}-1.active"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    local state
    if ! state="$(remote_marker_state "$marker")"; then
      fail "remote inactive-marker probe failed for query $query_id"
    fi
    case "$state" in
      absent) return 0 ;;
      present) sleep 0.1 ;;
      *) fail "remote inactive-marker probe returned invalid state for query $query_id: $state" ;;
    esac
  done
  fail "remote query $query_id kept its active signal after cancellation"
}

assert_same_healthy_query_service_container() {
  local expected_container_id="$1"
  local current_container_id
  if ! current_container_id="$(query_service_container_id)"; then
    fail "could not resolve query-service container after cancellation"
  fi
  [[ "$current_container_id" == "$expected_container_id" ]] || \
    fail "query service container changed during cancellation: expected $expected_container_id, got $current_container_id"
  query_service_container_running_healthy "$expected_container_id" || \
    fail "query-service container was not running and healthy after cancellation"
}

submit_preview "pekko-preview-$$" 'SELECT id, name FROM records WHERE id >= 2 LIMIT 2'
preview_id="$submitted_query_id"
created_queries+=("$preview_id")
preview_terminal="$(wait_for_terminal "$preview_id")"
[[ "$preview_terminal" == "FINISHED" ]] || \
  fail "supported PREVIEW did not finish: terminal=$preview_terminal status=$(<"$response_file")"
gateway_request GET "/api/queries/$preview_id/download"
[[ "$http_status" == "200" ]] || fail "download grant returned HTTP $http_status"
download_url="$(jq -er '.downloadUrl' "$response_file")"
case "$download_url" in
  /api/query-results/download*) download_path="$download_url" ;;
  http://*|https://*)
    download_authority_and_path="${download_url#*://}"
    download_path="/${download_authority_and_path#*/}"
    ;;
  *) fail "download grant used an unsupported URL" ;;
esac
"${compose[@]}" exec -T gateway-api curl --silent --show-error --fail --max-time 30 \
  -H "Authorization: Bearer $access_token" "http://127.0.0.1:8080$download_path" >"$download_file"
jq -e '
  .columns == ["id", "name"] and
  .types == ["INT NOT NULL", "STRING"] and
  .rows == [[2, "beta"], [3, "gamma"]] and
  .truncated == false
' "$download_file" >/dev/null || fail "downloaded Pekko JSON did not match fixture columns/types/rows/truncated"
echo "supported_preview=FINISHED result_contract=columns,types,rows,truncated"

submit_preview "pekko-join-$$" 'SELECT a.id FROM records a JOIN records b ON a.id = b.id'
join_id="$submitted_query_id"
created_queries+=("$join_id")
[[ "$(wait_for_terminal "$join_id")" == "FAILED" ]] || fail "JOIN was not rejected"
gateway_request GET "/api/queries/$join_id/status"
[[ "$(jq -er '.failureCode' "$response_file")" == "FAILED" ]] || fail "JOIN failureCode was not FAILED"
assert_no_result_artifacts "$join_id"
echo "join_rejection=FAILED result_artifacts=absent"

submit_preview "pekko-cancel-$$" 'SELECT id FROM wide_records'
cancel_id="$submitted_query_id"
created_queries+=("$cancel_id")
wait_for_status "$cancel_id" RUNNING 90
wait_for_remote_active "$cancel_id" 30
if ! cancel_query_service_container="$(query_service_container_id)"; then
  fail "could not capture query-service container before cancellation"
fi
query_service_container_running_healthy "$cancel_query_service_container" || \
  fail "query-service container was not running and healthy before cancellation"
gateway_request POST "/api/queries/$cancel_id/cancel"
[[ "$http_status" == "202" ]] || fail "cancel returned HTTP $http_status"
[[ "$(wait_for_terminal "$cancel_id")" == "CANCELLED" ]] || fail "cancelled query did not remain CANCELLED"
gateway_request GET "/api/queries/$cancel_id/status"
[[ "$(jq -er '.failureCode' "$response_file")" == "CANCELLED" ]] || fail "cancelled query failureCode was not CANCELLED"
wait_for_remote_inactive "$cancel_id" 30
assert_same_healthy_query_service_container "$cancel_query_service_container"
assert_no_result_artifacts "$cancel_id"
echo "active_cancel=CANCELLED query_service_container=$cancel_query_service_container result_artifacts=absent"

submit_preview "pekko-restart-$$" 'SELECT id FROM wide_records'
restart_id="$submitted_query_id"
created_queries+=("$restart_id")
wait_for_status "$restart_id" RUNNING 90
wait_for_remote_active "$restart_id" 30
gateway_request GET "/api/queries/$restart_id/status"
active_updated_at="$(jq -er '.updatedAt' "$response_file")"
restart_attempt="$(jq -er '.attempt' "$response_file")"
query_service_container="$("${compose[@]}" ps -q pekko-query-server)"
docker kill --signal KILL "$query_service_container" >/dev/null
query_service_exit_code="$(docker wait "$query_service_container")"
[[ "$query_service_exit_code" == "137" ]] || \
  fail "query service fault injection exited with $query_service_exit_code instead of SIGKILL 137"
[[ "$(docker inspect --format '{{.State.Status}}' "$query_service_container")" == "exited" ]] || \
  fail "query service did not stop after the active-query fault injection"
query_service_stopped_at="$(docker inspect --format '{{.State.FinishedAt}}' "$query_service_container")"
[[ "$query_service_stopped_at" > "$active_updated_at" ]] || \
  fail "query service stop was not observed after the remote-active query state"
[[ "$(wait_for_terminal "$restart_id")" == "FAILED" ]] || fail "stopping query service did not fail the active query"
gateway_request GET "/api/queries/$restart_id/status"
[[ "$(jq -er '.failureCode' "$response_file")" == "FAILED" ]] || fail "stopped-service query failureCode was not FAILED"
failed_updated_at="$(jq -er '.updatedAt' "$response_file")"
failure_transition_count="$(postgres_scalar "
  SELECT count(*)
  FROM query_job_transition_event event
  JOIN query_job job USING (query_id, attempt)
  WHERE event.query_id = '$restart_id'::uuid
    AND event.attempt = $restart_attempt
    AND event.from_status = 'RUNNING'
    AND event.to_status = 'FAILED'
    AND job.execution_backend = 'PEKKO'
    AND event.created_at >= '$query_service_stopped_at'::timestamptz
    AND event.created_at < '$query_service_stopped_at'::timestamptz + interval '20 seconds';")"
[[ "$failure_transition_count" == "1" ]] || \
  fail "missing causal PEKKO RUNNING->FAILED transition after SIGKILL: stopped_at=$query_service_stopped_at failed_at=$failed_updated_at"
assert_no_result_artifacts "$restart_id"
echo "active_service_stop=FAILED transition_count=$failure_transition_count stopped_at=$query_service_stopped_at failed_at=$failed_updated_at"
"${compose[@]}" start pekko-query-server >/dev/null
wait_for_health pekko-query-server 120

echo "no-Flink Pekko PREVIEW E2E passed: supported result, JOIN rejection, cancellation cleanup, restart failure"
