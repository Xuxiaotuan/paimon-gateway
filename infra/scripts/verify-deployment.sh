#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$repo_root/infra/docker-compose.yml"
kustomize_dir="$repo_root/infra/k8s"
postgresql_file="$kustomize_dir/postgresql.yaml"

required_files=(
  "$repo_root/gateway-api/Dockerfile"
  "$repo_root/query-runner/Dockerfile"
  "$repo_root/web/Dockerfile"
  "$repo_root/web/nginx.conf"
  "$repo_root/infra/gravitino/Dockerfile"
  "$repo_root/infra/.env.example"
  "$repo_root/infra/scripts/verify-postgresql-readonly.sh"
  "$compose_file"
  "$kustomize_dir/kustomization.yaml"
)

for required_file in "${required_files[@]}"; do
  test -f "$required_file" || {
    echo "missing deployment file: $required_file" >&2
    exit 1
  }
done

rendered="$(mktemp)"
trap 'rm -f "$rendered"' EXIT

docker compose --env-file "$repo_root/infra/.env.example" -f "$compose_file" config --quiet
kubectl kustomize "$kustomize_dir" >"$rendered"

session_resource="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: FlinkDeployment(\n|$)/ && /(^|\n)  name: paimon-query-session(\n|$)/ { print }' "$rendered")"
flink_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: flink-runtime(\n|$)/ { print }' "$rendered")"
gateway_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: gateway-api(\n|$)/ { print }' "$rendered")"
gravitino_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: gravitino(\n|$)/ { print }' "$rendered")"

test "$(grep -c '^kind: FlinkDeployment$' "$rendered")" -eq 1
test "$(grep -c '^kind: Secret$' "$rendered" || true)" -eq 0
grep -q 'claimName: paimon-query-results' "$rendered"
grep -q 'mountPath: /results' "$rendered"
grep -q 'local:///opt/flink/usrlib/paimon-query-runner.jar' "$rendered"
grep -q 'readOnlyRootFilesystem: true' "$rendered"
grep -q 'allowPrivilegeEscalation: false' "$rendered"
grep -q 'seccompProfile:' "$rendered"
grep -q 'type: RuntimeDefault' "$rendered"
test -n "$session_resource"
! grep -q '^  mode:' <<<"$session_resource"
session_pod_template="$(sed -n '/^  podTemplate:/,/^  serviceAccount:/p' <<<"$session_resource")"
grep -q 'paimon.company.com/runtime: flink' <<<"$session_pod_template"
test -n "$flink_policy"
flink_selector="$(grep -A2 '^  podSelector:$' <<<"$flink_policy")"
grep -q 'paimon.company.com/runtime: flink' <<<"$flink_selector"
test "$(grep -c 'paimon.company.com/runtime: flink' <<<"$flink_policy")" -ge 3
grep -q 'app.kubernetes.io/name: gateway-api' <<<"$flink_policy"
grep -q 'app.kubernetes.io/name: gravitino' <<<"$flink_policy"
grep -q 'kubernetes.io/metadata.name: kube-system' <<<"$flink_policy"
grep -q 'kubernetes.io/metadata.name: flink-operator' <<<"$flink_policy"
grep -q 'port: 8080' <<<"$flink_policy"
grep -q 'port: 8090' <<<"$flink_policy"
grep -q 'port: 8081' <<<"$flink_policy"
grep -q 'port: 53' <<<"$flink_policy"
grep -q 'port: 443' <<<"$flink_policy"
test -n "$gateway_policy"
grep -q 'app.kubernetes.io/name: gateway-web' <<<"$gateway_policy"
grep -q 'paimon.company.com/runtime: flink' <<<"$gateway_policy"
! grep -q 'podSelector: {}' <<<"$gateway_policy"
test -n "$gravitino_policy"
grep -q 'paimon.company.com/runtime: flink' <<<"$gravitino_policy"
grep -q 'mountPath: /var/run/postgresql' "$postgresql_file"

if rg -n 'your-registry|/opt/flink/lib/paimon-query-runner\.jar|kind:[[:space:]]+Secret|privileged:[[:space:]]+true' \
  --glob '!**/scripts/verify-deployment.sh' \
  "$repo_root/gateway-api/Dockerfile" \
  "$repo_root/query-runner/Dockerfile" \
  "$repo_root/web/Dockerfile" \
  "$repo_root/web/nginx.conf" \
  "$repo_root/infra/gravitino/Dockerfile" \
  "$repo_root/infra"; then
  echo "forbidden deployment placeholder or unsafe setting found" >&2
  exit 1
fi

if rg -n 'proxy_pass[^;]*/internal|location[^\{]*/internal[^\{]*\{[^}]*proxy_pass' "$repo_root/web/nginx.conf"; then
  echo "web must not proxy the internal callback API" >&2
  exit 1
fi

echo "deployment static verification passed"
