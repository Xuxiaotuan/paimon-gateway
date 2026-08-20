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
if [[ "$*" == "config get-contexts staging-cluster -o name" ]]; then
  printf '%s\n' staging-cluster
elif [[ "$*" == "config get-contexts production-cluster -o name" ]]; then
  printf '%s\n' production-cluster
elif [[ "$*" == "--context staging-cluster get namespace gateway-test -o name" ]]; then
  printf '%s\n' namespace/gateway-test
fi
EOF
cat >"$fake_bin/curl" <<'EOF'
#!/usr/bin/env bash
echo "curl $*" >>"$E2E_GATE_CALL_LOG"
exit 90
EOF
chmod +x "$fake_bin/kubectl" "$fake_bin/curl"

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
    exit 1
  }
}

run_rejected default-does-not-enter-live 'LIVE_E2E=true is required' env
test ! -s "$test_root/external-calls"

run_rejected missing-target 'E2E_KUBE_CONTEXT is required' env LIVE_E2E=true
test ! -s "$test_root/external-calls"

run_rejected production-context 'production-like context or namespace is forbidden' env \
  LIVE_E2E=true \
  E2E_KUBE_CONTEXT=production-cluster \
  E2E_NAMESPACE=gateway-test \
  GATEWAY_BASE_URL=https://gateway.invalid \
  E2E_USERNAME=test-user \
  E2E_PASSWORD=test-password \
  E2E_CATALOG=sales \
  E2E_SCHEMA=reporting \
  E2E_TABLE=orders \
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=production-cluster namespace=gateway-test'
test ! -s "$test_root/external-calls"

run_rejected confirmation-mismatch 'LIVE_E2E_CONFIRM must exactly equal' env \
  LIVE_E2E=true \
  E2E_KUBE_CONTEXT=staging-cluster \
  E2E_NAMESPACE=gateway-test \
  GATEWAY_BASE_URL=https://gateway.invalid \
  E2E_USERNAME=test-user \
  E2E_PASSWORD=test-password \
  E2E_CATALOG=sales \
  E2E_SCHEMA=reporting \
  E2E_TABLE=orders \
  LIVE_E2E_CONFIRM='yes'
test ! -s "$test_root/external-calls"

echo "live E2E gates fail closed"
