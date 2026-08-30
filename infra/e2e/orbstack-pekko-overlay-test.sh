#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
overlay="$repo_root/infra/k8s-overlays/orbstack-pekko"
e2e_script="$repo_root/infra/e2e/orbstack-pekko.sh"
probe_helpers="$repo_root/infra/e2e/orbstack-pekko-probes.sh"
download_helpers="$repo_root/infra/e2e/orbstack-pekko-download.sh"
rendered="$(mktemp)"
trap 'rm -f "$rendered"' EXIT

test -f "$overlay/kustomization.yaml" || {
  echo "missing OrbStack Pekko overlay: $overlay/kustomization.yaml" >&2
  exit 1
}

kubectl kustomize "$overlay" >"$rendered"

resource() {
  local kind="$1"
  local name="$2"
  awk -v kind="$kind" -v name="$name" 'BEGIN { RS="---" }
    $0 ~ "(^|\\n)kind: " kind "(\\n|$)" &&
    $0 ~ "(^|\\n)  name: " name "(\\n|$)" { print }' "$rendered"
}

test "$(grep -c '^kind: FlinkDeployment$' "$rendered" || true)" -eq 0
test "$(grep -c '^kind: Ingress$' "$rendered" || true)" -eq 0
test "$(grep -c '^kind: Se''cret$' "$rendered" || true)" -eq 0
test -z "$(resource ServiceAccount flink-runtime)"
test -z "$(resource Role flink-runtime)"
test -z "$(resource Role gateway-flink-resources)"
test -z "$(resource RoleBinding flink-runtime)"
test -z "$(resource RoleBinding gateway-flink-resources)"
test -z "$(resource NetworkPolicy flink-runtime)"

gateway_config="$(resource ConfigMap paimon-gateway-config)"
gateway_deployment="$(resource Deployment gateway-api)"
web_deployment="$(resource Deployment gateway-web)"
results_pvc="$(resource PersistentVolumeClaim paimon-query-results)"
warehouse_pvc="$(resource PersistentVolumeClaim paimon-warehouse)"
query_config="$(resource ConfigMap paimon-query-server-config)"
fixture_job="$(resource Job paimon-fixture)"
gravitino_bootstrap_job="$(resource Job gravitino-bootstrap)"
gravitino_deployment="$(resource Deployment gravitino)"
gravitino_policy="$(resource NetworkPolicy gravitino)"
gravitino_bootstrap_policy="$(resource NetworkPolicy gravitino-bootstrap)"
probe_egress_policy="$(resource NetworkPolicy orbstack-allowed-probe-egress)"
probe_ingress_policy="$(resource NetworkPolicy orbstack-allowed-probe-to-pekko)"
gateway_policy="$(resource NetworkPolicy gateway-api)"

test -n "$gateway_config"
grep -q 'GATEWAY_PREVIEW_BACKEND: pekko' <<<"$gateway_config"
grep -q 'GATEWAY_EXECUTION_PREVIEW_BACKEND: pekko' <<<"$gateway_config"
grep -q 'PEKKO_ENABLED: "true"' <<<"$gateway_config"
grep -q 'FLINK_RECOVERY_ENABLED: "false"' <<<"$gateway_config"
grep -q 'GATEWAY_AUTH_BOOTSTRAP_USERNAME: acceptance-user' <<<"$gateway_config"
grep -q 'GATEWAY_AUTH_BOOTSTRAP_TENANT_ID: task-10-e2e' <<<"$gateway_config"

test -n "$gateway_deployment"
grep -q '^  replicas: 1$' <<<"$gateway_deployment"
grep -q '^    type: Recreate$' <<<"$gateway_deployment"
grep -q 'automountServiceAccountToken: false' <<<"$gateway_deployment"
grep -q 'image: paimon-gateway-api:orbstack-local' <<<"$gateway_deployment"

test -n "$web_deployment"
grep -q '^  replicas: 1$' <<<"$web_deployment"

test -n "$results_pvc"
grep -q 'accessModes:' <<<"$results_pvc"
grep -q -- '- ReadWriteOnce' <<<"$results_pvc"
! grep -q 'ReadWriteMany' <<<"$results_pvc"
grep -q 'storage: 2Gi' <<<"$results_pvc"

test -n "$warehouse_pvc"
grep -q 'storage: 2Gi' <<<"$warehouse_pvc"

test -n "$query_config"
grep -A8 'e2e-read-hook' <<<"$query_config" | grep -q 'enabled = true'
grep -A8 'e2e-read-hook' <<<"$query_config" | grep -q 'confirmation = "task-10-e2e-slow-read-only"'
grep -A8 'e2e-read-hook' <<<"$query_config" | grep -q 'tenant-id = "task-10-e2e"'
grep -A8 'e2e-read-hook' <<<"$query_config" | grep -q 'row-delay-millis = 5000'

test -n "$fixture_job"
grep -q 'image: paimon-pekko-fixture:1.0.0' <<<"$fixture_job"
grep -q 'name: JAVA_TOOL_OPTIONS' <<<"$fixture_job"
grep -q 'value: -Xms256m -Xmx768m' <<<"$fixture_job"
grep -q 'mountPath: /warehouse' <<<"$fixture_job"
grep -q 'claimName: paimon-warehouse' <<<"$fixture_job"
grep -q 'restartPolicy: Never' <<<"$fixture_job"

test -n "$gravitino_bootstrap_job"
grep -q 'image: paimon-gravitino:1.2.0' <<<"$gravitino_bootstrap_job"
grep -q 'mountPath: /warehouse' <<<"$gravitino_bootstrap_job"
grep -q 'readOnly: true' <<<"$gravitino_bootstrap_job"
grep -q 'claimName: paimon-warehouse' <<<"$gravitino_bootstrap_job"
grep -q 'GRAVITINO_METALAKE' <<<"$gravitino_bootstrap_job"
grep -q 'value: default' <<<"$gravitino_bootstrap_job"
grep -q 'GRAVITINO_CATALOG' <<<"$gravitino_bootstrap_job"
grep -q 'value: local' <<<"$gravitino_bootstrap_job"

test -n "$gravitino_deployment"
grep -A3 'mountPath: /warehouse' <<<"$gravitino_deployment" | grep -q 'readOnly: true'
grep -q 'claimName: paimon-warehouse' <<<"$gravitino_deployment"

test -n "$gravitino_policy"
grep -q 'app.kubernetes.io/name: gravitino-bootstrap' <<<"$gravitino_policy"
test -n "$gravitino_bootstrap_policy"
grep -q 'app.kubernetes.io/name: gravitino' <<<"$gravitino_bootstrap_policy"
grep -q 'port: 8090' <<<"$gravitino_bootstrap_policy"
grep -q 'kubernetes.io/metadata.name: kube-system' <<<"$gravitino_bootstrap_policy"

test -n "$probe_egress_policy"
grep -q 'paimon-gateway.io/network-probe: allowed' <<<"$probe_egress_policy"
grep -q 'app.kubernetes.io/name: pekko-query-server' <<<"$probe_egress_policy"
grep -q 'port: 8091' <<<"$probe_egress_policy"
test -n "$probe_ingress_policy"
grep -q 'paimon-gateway.io/network-probe: allowed' <<<"$probe_ingress_policy"
grep -q 'app.kubernetes.io/name: pekko-query-server' <<<"$probe_ingress_policy"

test -n "$gateway_policy"
! grep -q 'cidr: 0.0.0.0/0' <<<"$gateway_policy"
! grep -q 'port: 443' <<<"$gateway_policy"
! grep -q 'paimon.company.com/runtime: flink' <<<"$gateway_policy"

# A healthy local cluster can briefly stall while the JVM workloads restart. The
# allowed path must retry a bounded number of times and print the failed probe's
# own output, while the denied path remains a single strict enforcement check.
grep -q '^run_allowed_network_probe() {' "$e2e_script"
grep -q '^  local max_attempts=3$' "$e2e_script"
grep -q 'kube -n "$namespace" logs "$pod" >&2' "$e2e_script"
grep -q '^run_allowed_network_probe before ||' "$e2e_script"
grep -q '^run_denied_network_probe ||' "$e2e_script"
grep -q '^run_allowed_network_probe after ||' "$e2e_script"
grep -q 'network-policy-blocked:(connection-refused|timeout)' "$e2e_script"

# Context rejection must be side-effect free, and every post-check operation is
# pinned to the context that was approved.
grep -q '^kube() {' "$e2e_script"
test "$(grep -c '^[[:space:]]*kubectl ' "$e2e_script")" -eq 1
scope_line="$(grep -n '^orbstack_scope_verified=true$' "$e2e_script" | cut -d: -f1)"
trap_line="$(grep -n '^trap cleanup EXIT INT TERM$' "$e2e_script" | cut -d: -f1)"
test -n "$scope_line"
test -n "$trap_line"
test "$trap_line" -gt "$scope_line"

# A retained namespace must execute the current fixture image again, and remote
# probe failures must never be accepted as absent files.
grep -q 'delete job paimon-fixture' "$e2e_script"
fixture_delete_line="$(grep -n 'delete job paimon-fixture' "$e2e_script" | head -n1 | cut -d: -f1)"
apply_line="$(grep -n 'apply -k "$overlay"' "$e2e_script" | cut -d: -f1)"
test "$fixture_delete_line" -lt "$apply_line"
grep -q '^probe_marker() {' "$e2e_script"
grep -q 'unexpected marker probe response' "$e2e_script"
grep -q 'ORBSTACK_RESULT_PROBE' "$e2e_script"
grep -q 'ORBSTACK_MARKER_PROBE' "$e2e_script"
grep -q 'result directory is a symlink' "$probe_helpers"
grep -q 'result artifact scan failed' "$probe_helpers"
grep -q "jq -er '.failureCode'" "$e2e_script"
grep -q '^wait_for_replacement_pod() {' "$e2e_script"
test "$(grep -c 'wait_for_replacement_pod .*_pod' "$e2e_script")" -eq 2
grep -q 'source "$repo_root/infra/e2e/orbstack-pekko-download.sh"' "$e2e_script"
grep -q 'curl --config "$config_file"' "$download_helpers"
! grep -q 'curl .*Authorization: Bearer' "$e2e_script" "$download_helpers"

# Exercise the production download helper through a fake curl. This proves the
# protected file contains the secret material while curl's argv contains only
# the config path, and prevents a future direct signed-URL regression.
test -f "$download_helpers"
# shellcheck source=orbstack-pekko-download.sh
source "$download_helpers"
download_test_root="$(mktemp -d)"
fake_bin="$download_test_root/bin"
mkdir "$fake_bin"
cat >"$fake_bin/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"$FAKE_CURL_ARGV_LOG"
config_file=""
while (( $# > 0 )); do
  if [[ "$1" == "--config" ]]; then
    config_file="$2"
    shift 2
  else
    shift
  fi
done
[[ -n "$config_file" ]]
mode="$(stat -f '%Lp' "$config_file" 2>/dev/null || stat -c '%a' "$config_file")"
[[ "$mode" == "600" ]]
grep -Fq "url = \"$FAKE_CURL_URL\"" "$config_file"
grep -Fq "header = \"Authorization: Bearer $FAKE_CURL_TOKEN\"" "$config_file"
if grep -Fq "$FAKE_CURL_URL" "$FAKE_CURL_ARGV_LOG" ||
   grep -Fq "$FAKE_CURL_TOKEN" "$FAKE_CURL_ARGV_LOG"; then
  exit 70
fi
touch "$FAKE_CURL_CALLED"
EOF
chmod 700 "$fake_bin/curl"
download_config="$download_test_root/download.conf"
download_output="$download_test_root/result.json"
argv_log="$download_test_root/argv.log"
curl_called="$download_test_root/called"
sentinel_url='https://signed.invalid/result?signature=url-sentinel'
sentinel_token='jwt-token-sentinel'
: >"$download_config"
chmod 644 "$download_config"
FAKE_CURL_ARGV_LOG="$argv_log" \
FAKE_CURL_URL="$sentinel_url" \
FAKE_CURL_TOKEN="$sentinel_token" \
FAKE_CURL_CALLED="$curl_called" \
PATH="$fake_bin:$PATH" \
  orbstack_download_with_protected_config \
    "$download_config" "$sentinel_url" "$sentinel_token" "$download_output"
test -f "$curl_called"
test "$(wc -l <"$argv_log" | tr -d ' ')" -eq 2
test "$(sed -n '1p' "$argv_log")" == "--config"
test "$(sed -n '2p' "$argv_log")" == "$download_config"
test "$(wc -c <"$download_config" | tr -d ' ')" -eq 0
find "$download_test_root" -depth -delete

echo "OrbStack Pekko overlay contract passed"
