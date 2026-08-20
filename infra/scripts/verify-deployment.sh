#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$repo_root/infra/docker-compose.yml"
kustomize_dir="$repo_root/infra/k8s"

required_files=(
  "$repo_root/gateway-api/Dockerfile"
  "$repo_root/query-runner/Dockerfile"
  "$repo_root/web/Dockerfile"
  "$repo_root/web/nginx.conf"
  "$repo_root/infra/gravitino/Dockerfile"
  "$repo_root/infra/.env.example"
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

test "$(grep -c '^kind: FlinkDeployment$' "$rendered")" -eq 1
test "$(grep -c '^kind: Secret$' "$rendered" || true)" -eq 0
grep -q 'claimName: paimon-query-results' "$rendered"
grep -q 'mountPath: /results' "$rendered"
grep -q 'local:///opt/flink/usrlib/paimon-query-runner.jar' "$rendered"
grep -q 'readOnlyRootFilesystem: true' "$rendered"
grep -q 'allowPrivilegeEscalation: false' "$rendered"
grep -q 'seccompProfile:' "$rendered"
grep -q 'type: RuntimeDefault' "$rendered"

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
