#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# shellcheck source=infra/e2e/pekko-preview-helpers.sh
source "$script_dir/pekko-preview-helpers.sh"

fail_test() {
  echo "FAIL: $1" >&2
  exit 1
}

assert_equals() {
  local expected="$1"
  local actual="$2"
  local description="$3"
  [[ "$actual" == "$expected" ]] || \
    fail_test "$description: expected '$expected', got '$actual'"
}

test_root="$(mktemp -d)"
cleanup() {
  chmod -R u+rwx "$test_root" 2>/dev/null || true
  rm -rf "$test_root"
}
trap cleanup EXIT INT TERM

fake_compose_mode="execute-payload"
expected_service=""
fake_ps_container_id=""

fake_compose() {
  case "${1:-}" in
    exec)
      [[ "${2:-}" == "-T" && "${3:-}" == "$expected_service" ]] || \
        fail_test "production helper used unexpected compose exec arguments"
      [[ "${4:-}" == "sh" && "${5:-}" == "-c" && "${7:-}" == "sh" ]] || \
        fail_test "production helper did not invoke a sh -c payload"
      if [[ "$fake_compose_mode" == "exec-failure" ]]; then
        echo "fake compose exec failure for ${3:-unknown}" >&2
        return 42
      fi
      [[ "$fake_compose_mode" == "execute-payload" ]] || \
        fail_test "unexpected fake Compose mode: $fake_compose_mode"
      local remote_shell="$4"
      local payload="$6"
      shift 7
      "$remote_shell" -c "$payload" sh "$@"
      ;;
    ps)
      [[ "${2:-}" == "-q" && "${3:-}" == "pekko-query-server" && $# -eq 3 ]] || \
        fail_test "production helper used unexpected compose ps arguments"
      [[ -n "$fake_ps_container_id" ]] || {
        echo "fake compose ps failure" >&2
        return 43
      }
      printf '%s\n' "$fake_ps_container_id"
      ;;
    *)
      fail_test "unexpected Compose operation: ${1:-missing}"
      ;;
  esac
}

compose=(fake_compose)

signal_dir="$test_root/signals"
mkdir -p "$signal_dir"
marker="$signal_dir/query-1.active"

expected_service="pekko-query-server"
assert_equals absent "$(remote_marker_state "$marker")" "absent marker state"

: >"$marker"
assert_equals present "$(remote_marker_state "$marker")" "present marker state"
rm -f "$marker"

marker_target="$signal_dir/real-marker"
: >"$marker_target"
ln -s "$marker_target" "$marker"
if symlink_error="$(remote_marker_state "$marker" 2>&1)"; then
  fail_test "marker helper accepted a symlink to a regular file"
fi
[[ "$symlink_error" == *"symbolic link"* ]] || \
  fail_test "symlink marker diagnostic was not preserved: $symlink_error"
rm -f "$marker"

mkdir "$marker"
if malformed_marker_error="$(remote_marker_state "$marker" 2>&1)"; then
  fail_test "marker helper accepted a non-file marker type"
fi
[[ "$malformed_marker_error" == *"not a regular file"* ]] || \
  fail_test "malformed marker diagnostic was not preserved: $malformed_marker_error"
rmdir "$marker"

result_root="$test_root/results"
result_attempt="$result_root/tenant/query-1/0"
mkdir -p "$result_attempt"

expected_service="gateway-api"
assert_equals absent "$(remote_result_artifact_state query-1 "$result_root")" \
  "empty result root state"

artifact="$result_attempt/data.json"
: >"$artifact"
assert_equals $'present\n'"$artifact" \
  "$(remote_result_artifact_state query-1 "$result_root")" "present result artifact state"
rm -f "$artifact"

blocked_root="$test_root/blocked-results"
blocked_child="$blocked_root/denied"
mkdir -p "$blocked_child"
chmod 000 "$blocked_child"
find_failure_mode="permission-denied directory"
if find_error="$(remote_result_artifact_state query-1 "$blocked_root" 2>&1)"; then
  chmod u+rwx "$blocked_child"
  find_failure_mode="injected failing find"
  failing_find="$test_root/failing-find"
  printf '%s\n' '#!/bin/sh' 'echo "forced find failure" >&2' 'exit 23' >"$failing_find"
  chmod u+x "$failing_find"
  if find_error="$(remote_result_artifact_state query-1 "$blocked_root" "$failing_find" 2>&1)"; then
    fail_test "result helper accepted an injected find failure"
  fi
fi
chmod u+rwx "$blocked_child"
[[ "$find_error" == *"Permission denied"* || "$find_error" == *"forced find failure"* ]] || \
  fail_test "result helper lost find stderr: $find_error"
[[ "$find_error" == *"result artifact scan failed"* ]] || \
  fail_test "result helper did not report the failed artifact scan"

fake_compose_mode="exec-failure"
expected_service="pekko-query-server"
if marker_error="$(remote_marker_state "$marker" 2>&1)"; then
  fail_test "marker helper accepted a failed compose exec"
fi
[[ "$marker_error" == *"fake compose exec failure for pekko-query-server"* ]] || \
  fail_test "marker helper lost compose exec stderr"

expected_service="gateway-api"
if artifact_error="$(remote_result_artifact_state query-1 "$result_root" 2>&1)"; then
  fail_test "result artifact helper accepted a failed compose exec"
fi
[[ "$artifact_error" == *"fake compose exec failure for gateway-api"* ]] || \
  fail_test "result artifact helper lost compose exec stderr"
fake_compose_mode="execute-payload"

container_id="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
fake_ps_container_id="$container_id"
assert_equals "$container_id" "$(query_service_container_id)" "query-service container ID"

docker_mode="healthy"
expected_inspect_container_id="$container_id"
docker() {
  [[ "${1:-}" == "inspect" && "${2:-}" == "--format" ]] || \
    fail_test "production helper used unexpected docker inspect arguments"
  [[ "${3:-}" == '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}missing{{end}}' ]] || \
    fail_test "production helper used an incomplete container state/health template"
  [[ "${4:-}" == "$expected_inspect_container_id" && $# -eq 4 ]] || \
    fail_test "production helper inspected the wrong container"
  case "$docker_mode" in
    healthy) printf '%s\n' 'running|healthy' ;;
    missing-health) printf '%s\n' 'running|missing' ;;
    unhealthy) printf '%s\n' 'running|unhealthy' ;;
    inspect-failure)
      echo "fake docker inspect failure" >&2
      return 44
      ;;
    *) fail_test "unexpected fake Docker mode: $docker_mode" ;;
  esac
}

query_service_container_running_healthy "$container_id" || \
  fail_test "healthy query-service container was rejected"

docker_mode="missing-health"
if query_service_container_running_healthy "$container_id" >/dev/null 2>&1; then
  fail_test "query-service container without a health check was accepted"
fi

docker_mode="unhealthy"
if query_service_container_running_healthy "$container_id" >/dev/null 2>&1; then
  fail_test "unhealthy query-service container was accepted"
fi

docker_mode="inspect-failure"
if inspect_error="$(query_service_container_running_healthy "$container_id" 2>&1)"; then
  fail_test "failed docker inspect was accepted"
fi
[[ "$inspect_error" == *"fake docker inspect failure"* ]] || \
  fail_test "container helper lost docker inspect stderr"

echo "Pekko preview helper regression passed (find failure: $find_failure_mode)."
