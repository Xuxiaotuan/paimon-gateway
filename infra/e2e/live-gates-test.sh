#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
live_script="$repo_root/infra/e2e/preview-export-cancel.sh"
test_root="$(mktemp -d)"
trap 'rm -rf "$test_root"' EXIT

fake_bin="$test_root/bin"
mkdir -p "$fake_bin"
touch "$test_root/external-calls"

cat >"$fake_bin/kubectl" <<'EOF'
#!/usr/bin/env bash
echo "kubectl $*" >>"$E2E_GATE_CALL_LOG"
case "$*" in
  "config get-contexts staging-cluster -o name")
    printf '%s\n' staging-cluster
    ;;
  "--context staging-cluster get namespace gateway-test -o name")
    printf '%s\n' namespace/gateway-test
    ;;
  "--context staging-cluster -n gateway-test get service gateway-api -o jsonpath={range .spec.ports[*]}{.name}{\"=\"}{.port}{\"\\n\"}{end}")
    printf '%s\n' 'http=8080'
    ;;
  "--context staging-cluster -n gateway-test get service missing-gateway -o jsonpath={range .spec.ports[*]}{.name}{\"=\"}{.port}{\"\\n\"}{end}")
    exit 44
    ;;
  "--context staging-cluster -n gateway-test port-forward --address 127.0.0.1 service/gateway-api 18080:8080")
    if [[ "${E2E_GATE_FAKE_PORT_FORWARD_FAIL:-}" == "true" ]]; then
      exit 42
    fi
    while :; do sleep 1; done
    ;;
esac
EOF
cat >"$fake_bin/curl" <<'EOF'
#!/usr/bin/env bash
echo "curl $*" >>"$E2E_GATE_CALL_LOG"
if [[ "$*" == *"http://127.0.0.1:18080/actuator/health/readiness"* ]]; then
  [[ "${E2E_GATE_FAKE_HEALTH:-}" == "ok" ]]
  exit
fi
printf '%s' 503
EOF
chmod +x "$fake_bin/kubectl" "$fake_bin/curl"

common_live_env=(
  env
  LIVE_E2E=true
  E2E_KUBE_CONTEXT=staging-cluster
  E2E_NAMESPACE=gateway-test
  E2E_GATEWAY_SERVICE=gateway-api
  E2E_GATEWAY_SERVICE_PORT=8080
  E2E_LOCAL_PORT=18080
  E2E_FORWARD_TIMEOUT_SECONDS=1
  E2E_USERNAME=test-user
  E2E_PASSWORD=test-password
  E2E_CATALOG=sales
  E2E_SCHEMA=reporting
  E2E_TABLE=orders
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=gateway-api:8080 actions=preview,export,cancel,audit'
)

run_rejected() {
  local name="$1"
  local expected="$2"
  shift 2
  : >"$test_root/external-calls"
  if env -i PATH="$fake_bin:/usr/bin:/bin" HOME="$test_root" \
      E2E_GATE_CALL_LOG="$test_root/external-calls" "$@" \
      "$live_script" >"$test_root/$name.out" 2>&1; then
    echo "$name unexpectedly passed" >&2
    exit 1
  fi
  grep -Fq "$expected" "$test_root/$name.out" || {
    echo "$name did not report the expected refusal: $expected" >&2
    cat "$test_root/$name.out" >&2
    exit 1
  }
}

assert_no_external_calls() {
  test ! -s "$test_root/external-calls" || {
    echo "unexpected external call:" >&2
    cat "$test_root/external-calls" >&2
    exit 1
  }
}

assert_no_post() {
  if grep -E '^curl .*(^|[[:space:]])(-X|--request)[[:space:]]+POST([[:space:]]|$)' \
      "$test_root/external-calls" >/dev/null; then
    echo "mutating curl occurred before all live gates passed:" >&2
    cat "$test_root/external-calls" >&2
    exit 1
  fi
}

run_rejected default-does-not-enter-live 'LIVE_E2E=true is required' env
assert_no_external_calls

for target in prod01-cluster production01-cluster PROD01-cluster; do
  run_rejected "context-$target" 'production-like context or namespace is forbidden' \
    "${common_live_env[@]}" E2E_KUBE_CONTEXT="$target"
  assert_no_external_calls
done

for target in gateway-prod01 gateway-production01 gateway-Production01; do
  run_rejected "namespace-$target" 'production-like context or namespace is forbidden' \
    "${common_live_env[@]}" E2E_NAMESPACE="$target"
  assert_no_external_calls
done

run_rejected empty-context 'E2E_KUBE_CONTEXT is required' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=
assert_no_external_calls

run_rejected empty-namespace 'E2E_NAMESPACE is required' \
  "${common_live_env[@]}" E2E_NAMESPACE=
assert_no_external_calls

run_rejected default-context 'empty/default context or namespace is forbidden' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=default
assert_no_external_calls

run_rejected default-namespace 'empty/default context or namespace is forbidden' \
  "${common_live_env[@]}" E2E_NAMESPACE=default
assert_no_external_calls

run_rejected context-without-nonprod-marker 'context and namespace must each contain an explicit nonproduction marker' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=team-cluster
assert_no_external_calls

run_rejected namespace-without-nonprod-marker 'context and namespace must each contain an explicit nonproduction marker' \
  "${common_live_env[@]}" E2E_NAMESPACE=gateway
assert_no_external_calls

run_rejected arbitrary-url-refused 'GATEWAY_BASE_URL is not accepted in live mode' \
  "${common_live_env[@]}" GATEWAY_BASE_URL=https://gateway.invalid
assert_no_external_calls

run_rejected confirmation-mismatch 'LIVE_E2E_CONFIRM must exactly equal' \
  "${common_live_env[@]}" LIVE_E2E_CONFIRM=yes
assert_no_external_calls

run_rejected missing-service 'configured Gateway Service does not exist in context=staging-cluster namespace=gateway-test' \
  "${common_live_env[@]}" E2E_GATEWAY_SERVICE=missing-gateway \
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=missing-gateway:8080 actions=preview,export,cancel,audit'
assert_no_post

run_rejected service-port-mismatch 'configured Gateway Service does not expose port 9090' \
  "${common_live_env[@]}" E2E_GATEWAY_SERVICE_PORT=9090 \
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=gateway-api:9090 actions=preview,export,cancel,audit'
assert_no_post

run_rejected port-forward-failure 'Gateway Service port-forward exited before readiness' \
  "${common_live_env[@]}" E2E_GATE_FAKE_PORT_FORWARD_FAIL=true
assert_no_post

run_rejected health-failure 'Gateway Service port-forward did not become healthy within 1 seconds' \
  "${common_live_env[@]}"
assert_no_post

run_rejected healthy-forward-reaches-login 'Gateway request failed: POST /api/auth/login returned HTTP 503' \
  "${common_live_env[@]}" E2E_GATE_FAKE_HEALTH=ok
grep -Fq 'kubectl --context staging-cluster -n gateway-test port-forward --address 127.0.0.1 service/gateway-api 18080:8080' \
  "$test_root/external-calls"
grep -E '^curl .*POST .*http://127\.0\.0\.1:18080/api/auth/login$' "$test_root/external-calls" >/dev/null
if grep -Fq 'gateway.invalid' "$test_root/external-calls"; then
  echo "live requests used an arbitrary Gateway URL" >&2
  exit 1
fi

echo "live E2E gates fail closed and bind to the selected Gateway Service"
