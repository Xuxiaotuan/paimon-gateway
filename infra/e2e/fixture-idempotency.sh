#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$repo_root/infra/docker-compose.yml"
env_file="$repo_root/infra/.env.example"
project="paimon-fixture-idempotency-$$"
query_container="${project}-query"
first_log="$(mktemp)"
second_log="$(mktemp)"
partial_log="$(mktemp)"
response_file="$(mktemp)"
marker="/warehouse/.paimon-gateway-fixture-v1"
volume="${project}_paimon-warehouse"

compose=(docker compose --env-file "$env_file" -f "$compose_file" -p "$project")

cleanup() {
  docker rm -f "$query_container" >/dev/null 2>&1 || true
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  for file in "$first_log" "$second_log" "$partial_log" "$response_file"; do
    test ! -e "$file" || unlink "$file"
  done
}
trap cleanup EXIT INT TERM

for command in docker jq; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "$command is required" >&2
    exit 1
  }
done

"${compose[@]}" build paimon-fixture pekko-query-server >/dev/null
"${compose[@]}" run --rm --no-deps paimon-fixture >"$first_log" 2>&1
"${compose[@]}" run --rm --no-deps paimon-fixture >"$second_log" 2>&1

grep -q 'fixture validation passed: records=3 wide_records=256 splits=256' "$first_log" || {
  echo "first fixture run did not validate exact rows and splits before publishing its marker" >&2
  tail -n 20 "$first_log" >&2
  exit 1
}
grep -q 'fixture marker valid; existing warehouse unchanged: records=3 wide_records=256 splits=256' "$second_log" || {
  echo "second fixture run did not validate and skip the retained warehouse" >&2
  tail -n 20 "$second_log" >&2
  exit 1
}

docker run --rm --entrypoint sh -v "$volume:/warehouse:ro" paimon-pekko-fixture:1.0.0 \
  -c 'test "$(cat '"$marker"')" = paimon-gateway-fixture-v1'

docker run -d --name "$query_container" \
  -e PEKKO_QUERY_SERVICE_TOKEN=task-10-compose-test-token \
  -v "$repo_root/infra/pekko/application-compose.conf:/etc/paimon-query/application-prod.conf:ro" \
  -v "$volume:/warehouse:ro" \
  paimon-pekko-query-server:1.0.0 >/dev/null

health=starting
for _ in $(seq 1 30); do
  health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$query_container")"
  [[ "$health" == healthy ]] && break
  sleep 1
done
[[ "$health" == healthy ]] || {
  docker logs "$query_container" >&2
  exit 1
}

query() {
  local query_id="$1"
  local sql="$2"
  local request
  request="$(jq -nc --arg queryId "$query_id" --arg sql "$sql" '{
    protocolVersion:"2", queryId:$queryId, attempt:1, tenantId:"task-10-e2e",
    catalog:"local", database:"default", sql:$sql, snapshot:null,
    limits:{maxRows:1000,timeoutMillis:30000,maxSplits:256,parallelism:4,maxResultBytes:2097152}
  }')"
  docker exec "$query_container" curl --silent --show-error --fail --max-time 40 \
    -H 'Authorization: Bearer task-10-compose-test-token' \
    -H 'Content-Type: application/json' \
    --data "$request" http://127.0.0.1:8091/internal/v1/queries >"$response_file"
}

query 11111111-1111-4111-8111-111111111111 'SELECT id, name FROM records'
jq -e '
  .columns == ["id", "name"] and
  .types == ["INT NOT NULL", "STRING"] and
  (.rows | sort_by(.[0])) == [[1,"alpha"],[2,"beta"],[3,"gamma"]] and
  .truncated == false
' "$response_file" >/dev/null

query 22222222-2222-4222-8222-222222222222 'SELECT id FROM wide_records'
jq -e '
  .columns == ["id"] and
  .types == ["INT NOT NULL"] and
  (.rows | length) == 256 and
  ([.rows[][0]] | unique | length) == 256 and
  .truncated == false
' "$response_file" >/dev/null

docker rm -f "$query_container" >/dev/null
docker run --rm --entrypoint sh -v "$volume:/warehouse" paimon-pekko-fixture:1.0.0 \
  -c 'unlink '"$marker"''

if "${compose[@]}" run --rm --no-deps paimon-fixture >"$partial_log" 2>&1; then
  echo "fixture accepted an unmarked non-empty warehouse" >&2
  exit 1
fi
grep -q 'warehouse contains fixture data without a validated marker; refusing to modify it' "$partial_log"

echo "fixture idempotency passed: retained volume stayed at records=3, wide_records=256, splits=256"
