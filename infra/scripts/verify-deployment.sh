#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="$repo_root/infra/docker-compose.yml"
kustomize_dir="$repo_root/infra/k8s"
rollback_stage1_dir="$repo_root/infra/k8s-overlays/pekko-rollback-stage-1"
rollback_stage2_dir="$repo_root/infra/k8s-overlays/pekko-rollback-stage-2"
orbstack_pekko_dir="$repo_root/infra/k8s-overlays/orbstack-pekko"
postgresql_file="$kustomize_dir/postgresql.yaml"
pekko_dockerfile="$repo_root/pekko-query-server/Dockerfile"
pekko_compose_config="$repo_root/infra/pekko/application-compose.conf"
pekko_health_probe="$repo_root/infra/pekko/PekkoHealthProbe.java"
pekko_e2e="$repo_root/infra/e2e/pekko-preview.sh"
pekko_e2e_helpers="$repo_root/infra/e2e/pekko-preview-helpers.sh"
pekko_e2e_helpers_test="$repo_root/infra/e2e/pekko-preview-helpers-test.sh"
gateway_e2e_runtime_dockerfile="$repo_root/infra/e2e/gateway-runtime.Dockerfile"
gateway_e2e_runtime_compose="$repo_root/infra/e2e/pekko-preview-runtime.compose.yml"
gateway_e2e_health_probe="$repo_root/infra/e2e/GatewayHealthProbe.java"
fixture_source="$repo_root/infra/e2e/PaimonFixture.java"
deployment_doc="$repo_root/docs/DEPLOYMENT.md"
operations_doc="$repo_root/docs/OPERATIONS.md"
orbstack_pekko_e2e="$repo_root/infra/e2e/orbstack-pekko.sh"
orbstack_pekko_contract="$repo_root/infra/e2e/orbstack-pekko-overlay-test.sh"
orbstack_pekko_guard_test="$repo_root/infra/e2e/orbstack-pekko-guard-test.sh"
orbstack_pekko_probes="$repo_root/infra/e2e/orbstack-pekko-probes.sh"
orbstack_pekko_probes_test="$repo_root/infra/e2e/orbstack-pekko-probes-test.sh"

required_files=(
  "$repo_root/gateway-api/Dockerfile"
  "$repo_root/query-runner/Dockerfile"
  "$repo_root/web/Dockerfile"
  "$repo_root/web/nginx.conf"
  "$repo_root/infra/gravitino/Dockerfile"
  "$pekko_dockerfile"
  "$pekko_health_probe"
  "$repo_root/infra/.env.example"
  "$repo_root/infra/pekko/application-compose.conf"
  "$repo_root/infra/e2e/PaimonFixture.java"
  "$repo_root/infra/e2e/fixture-idempotency.sh"
  "$repo_root/infra/e2e/pekko-preview.sh"
  "$gateway_e2e_runtime_dockerfile"
  "$gateway_e2e_runtime_compose"
  "$gateway_e2e_health_probe"
  "$pekko_e2e_helpers"
  "$pekko_e2e_helpers_test"
  "$repo_root/infra/scripts/verify-postgresql-readonly.sh"
  "$deployment_doc"
  "$operations_doc"
  "$compose_file"
  "$kustomize_dir/pekko-query-server.yaml"
  "$kustomize_dir/kustomization.yaml"
  "$rollback_stage1_dir/kustomization.yaml"
  "$rollback_stage1_dir/gateway-config-patch.yaml"
  "$rollback_stage1_dir/pekko-query-server-patch.yaml"
  "$rollback_stage2_dir/kustomization.yaml"
  "$rollback_stage2_dir/gateway-config-patch.yaml"
  "$rollback_stage2_dir/gateway-remove-token-patch.yaml"
  "$rollback_stage2_dir/pekko-query-server-patch.yaml"
  "$orbstack_pekko_dir/kustomization.yaml"
  "$orbstack_pekko_dir/fixture-job.yaml"
  "$orbstack_pekko_dir/network-policy-probe.yaml"
  "$orbstack_pekko_e2e"
  "$orbstack_pekko_contract"
  "$orbstack_pekko_guard_test"
  "$orbstack_pekko_probes"
  "$orbstack_pekko_probes_test"
)

for command in docker jq kubectl rg; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "missing deployment verification command: $command" >&2
    exit 1
  }
done

for required_file in "${required_files[@]}"; do
  test -f "$required_file" || {
    echo "missing deployment file: $required_file" >&2
    exit 1
  }
done

for upgrade_doc in "$deployment_doc" "$operations_doc"; do
  schema_probe="$(sed -n '/<!-- task10-schema-version-probe:start -->/,/<!-- task10-schema-version-probe:end -->/p' "$upgrade_doc")"
  v12_active_query="$(sed -n '/<!-- task10-v12-active-query:start -->/,/<!-- task10-v12-active-query:end -->/p' "$upgrade_doc")"

  test -n "$schema_probe" || {
    echo "missing Task 10 schema/Flyway version probe: $upgrade_doc" >&2
    exit 1
  }
  grep -q 'flyway_schema_history' <<<"$schema_probe"
  grep -q 'information_schema.columns' <<<"$schema_probe"
  grep -q "column_name = 'execution_owner'" <<<"$schema_probe"

  test -n "$v12_active_query" || {
    echo "missing Task 10 V12 active PEKKO query: $upgrade_doc" >&2
    exit 1
  }
  grep -q "execution_backend = 'PEKKO'" <<<"$v12_active_query"
  grep -q "status IN ('SUBMITTED', 'RUNNING')" <<<"$v12_active_query"
  if grep -q 'execution_owner' <<<"$v12_active_query"; then
    echo "V12 active PEKKO query must not reference execution_owner: $upgrade_doc" >&2
    exit 1
  fi
done

rendered="$(mktemp)"
compose_rendered="$(mktemp)"
rollback_stage1_rendered="$(mktemp)"
rollback_stage2_rendered="$(mktemp)"
trap 'rm -f "$rendered" "$compose_rendered" "$rollback_stage1_rendered" "$rollback_stage2_rendered"' EXIT

docker compose --env-file "$repo_root/infra/.env.example" -f "$compose_file" config --format json >"$compose_rendered"
kubectl kustomize "$kustomize_dir" >"$rendered"
kubectl kustomize "$rollback_stage1_dir" >"$rollback_stage1_rendered"
kubectl kustomize "$rollback_stage2_dir" >"$rollback_stage2_rendered"
"$orbstack_pekko_contract"
"$orbstack_pekko_guard_test"
"$orbstack_pekko_probes_test"

session_resource="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: FlinkDeployment(\n|$)/ && /(^|\n)  name: paimon-query-session(\n|$)/ { print }' "$rendered")"
flink_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: flink-runtime(\n|$)/ { print }' "$rendered")"
gateway_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: gateway-api(\n|$)/ { print }' "$rendered")"
gravitino_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: gravitino(\n|$)/ { print }' "$rendered")"
pekko_deployment="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Deployment(\n|$)/ && /(^|\n)  name: pekko-query-server(\n|$)/ { print }' "$rendered")"
pekko_service="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Service(\n|$)/ && /(^|\n)  name: pekko-query-server(\n|$)/ { print }' "$rendered")"
pekko_policy="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: NetworkPolicy(\n|$)/ && /(^|\n)  name: pekko-query-server(\n|$)/ { print }' "$rendered")"
pekko_config="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: ConfigMap(\n|$)/ && /(^|\n)  name: paimon-query-server-config(\n|$)/ { print }' "$rendered")"
gateway_config="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: ConfigMap(\n|$)/ && /(^|\n)  name: paimon-gateway-config(\n|$)/ { print }' "$rendered")"
rollback_stage1_gateway_config="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: ConfigMap(\n|$)/ && /(^|\n)  name: paimon-gateway-config(\n|$)/ { print }' "$rollback_stage1_rendered")"
rollback_stage1_gateway_deployment="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Deployment(\n|$)/ && /(^|\n)  name: gateway-api(\n|$)/ { print }' "$rollback_stage1_rendered")"
rollback_stage1_pekko_deployment="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Deployment(\n|$)/ && /(^|\n)  name: pekko-query-server(\n|$)/ { print }' "$rollback_stage1_rendered")"
rollback_stage2_gateway_config="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: ConfigMap(\n|$)/ && /(^|\n)  name: paimon-gateway-config(\n|$)/ { print }' "$rollback_stage2_rendered")"
rollback_stage2_gateway_deployment="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Deployment(\n|$)/ && /(^|\n)  name: gateway-api(\n|$)/ { print }' "$rollback_stage2_rendered")"
rollback_stage2_pekko_deployment="$(awk 'BEGIN { RS="---" }
  /(^|\n)kind: Deployment(\n|$)/ && /(^|\n)  name: pekko-query-server(\n|$)/ { print }' "$rollback_stage2_rendered")"

jq -e '.services["gateway-api"].environment.GATEWAY_PREVIEW_BACKEND == "pekko"' "$compose_rendered" >/dev/null
jq -e '.services["gateway-api"].environment.GATEWAY_EXECUTION_PREVIEW_BACKEND == "pekko"' "$compose_rendered" >/dev/null
jq -e '.services["gateway-api"].environment.PEKKO_ENABLED == "true"' "$compose_rendered" >/dev/null
jq -e '.services["gateway-api"].environment.PEKKO_QUERY_SERVICE_TOKEN == "task-10-compose-test-token"' "$compose_rendered" >/dev/null
jq -e '.services["pekko-query-server"].ports == null' "$compose_rendered" >/dev/null
jq -e 'any(.services["pekko-query-server"].volumes[]; .target == "/warehouse" and .read_only == true)' "$compose_rendered" >/dev/null
jq -e 'all(.services["pekko-query-server"].volumes[]; .target != "/results")' "$compose_rendered" >/dev/null
jq -e 'any(.services["gateway-api"].volumes[]; .target == "/results")' "$compose_rendered" >/dev/null
jq -e '.services["paimon-fixture"].restart == "no"' "$compose_rendered" >/dev/null
jq -e '.services["pekko-query-server"].environment.PEKKO_QUERY_E2E_READ_HOOK_ENABLED == "false"' "$compose_rendered" >/dev/null
jq -e '.services["pekko-query-server"].environment.PEKKO_QUERY_E2E_READ_HOOK_CONFIRMATION == "disabled"' "$compose_rendered" >/dev/null

grep -q '^USER 10003:10003$' "$pekko_dockerfile"
grep -q '^EXPOSE 8091$' "$pekko_dockerfile"
grep -q -- '-Dconfig.file=/etc/paimon-query/application-prod.conf' "$pekko_dockerfile"
grep -q '^include classpath("application.conf")$' "$pekko_compose_config"
test "$(grep -c '^FROM .*@sha256:[0-9a-f]\{64\}' "$pekko_dockerfile")" -eq "$(grep -c '^FROM ' "$pekko_dockerfile")"
! grep -Eq 'apt-get|apk add|curl|wget' "$pekko_dockerfile"
grep -q 'PekkoHealthProbe' "$pekko_dockerfile"
grep -q '^ARG TARGETARCH$' "$pekko_dockerfile"
grep -q 'linux/\$zstd_arch/libzstd-jni-1.5.5-11.so' "$pekko_dockerfile"
grep -q -- '-DZstdNativePath=/app/native/libzstd-jni-1.5.5-11.so' "$pekko_dockerfile"
grep -q '^ARG SOURCE_DATE_EPOCH=[0-9][0-9]*$' "$pekko_dockerfile"
! grep -q '^EXPOSE 8080$' "$pekko_dockerfile"
grep -q 'StandardCopyOption.ATOMIC_MOVE' "$fixture_source"
grep -q 'warehouse contains fixture data without a validated marker; refusing to modify it' "$fixture_source"
grep -q 'wait_for_remote_active' "$pekko_e2e"
grep -q "event.from_status = 'RUNNING'" "$pekko_e2e"
grep -q "event.to_status = 'FAILED'" "$pekko_e2e"
grep -q 'query_service_stopped_at' "$pekko_e2e"
grep -q '^PEKKO_ENABLED=true$' "$pekko_e2e"
grep -q 'mvn -o -B -ntp' "$pekko_e2e"
grep -q 'gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar' "$pekko_e2e"
grep -q 'GATEWAY_E2E_JAR_SHA256' "$pekko_e2e"
grep -q 'pekko-preview-runtime.compose.yml' "$pekko_e2e"
grep -q 'task10.gateway.jar-sha256' "$pekko_e2e"
test "$(grep -c '^FROM .*@sha256:[0-9a-f]\{64\}' "$gateway_e2e_runtime_dockerfile")" -eq 1
test "$(grep -c '^FROM ' "$gateway_e2e_runtime_dockerfile")" -eq 1
grep -q '^USER 10001:10001$' "$gateway_e2e_runtime_dockerfile"
grep -q '^COPY --chown=10001:10001 gateway-api/target/task10-e2e-runtime-root/ /$' "$gateway_e2e_runtime_dockerfile"
grep -q 'GatewayHealthProbe' "$gateway_e2e_runtime_dockerfile"
grep -q 'task10.gateway.jar-sha256' "$gateway_e2e_runtime_dockerfile"
! grep -Eq 'mvn|gradle|sbt|apt-get|apk add|curl|wget' "$gateway_e2e_runtime_dockerfile"
grep -q 'dockerfile: infra/e2e/gateway-runtime.Dockerfile' "$gateway_e2e_runtime_compose"
grep -q 'GATEWAY_E2E_JAR_SHA256' "$gateway_e2e_runtime_compose"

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
grep -q 'app.kubernetes.io/name: pekko-query-server' <<<"$gateway_policy"
grep -q 'port: 8091' <<<"$gateway_policy"
! grep -q 'podSelector: {}' <<<"$gateway_policy"
test -n "$gravitino_policy"
grep -q 'paimon.company.com/runtime: flink' <<<"$gravitino_policy"
grep -q 'app.kubernetes.io/name: pekko-query-server' <<<"$gravitino_policy"
grep -q 'mountPath: /var/run/postgresql' "$postgresql_file"
test -n "$pekko_deployment"
test -n "$pekko_service"
test -n "$pekko_policy"
test -n "$pekko_config"
grep -q 'runAsUser: 10003' <<<"$pekko_deployment"
grep -q 'readOnlyRootFilesystem: true' <<<"$pekko_deployment"
grep -q 'mountPath: /etc/paimon-query/application-prod.conf' <<<"$pekko_deployment"
grep -q 'subPath: application-prod.conf' <<<"$pekko_deployment"
grep -q 'include classpath("application.conf")' <<<"$pekko_config"
grep -A6 'e2e-read-hook' <<<"$pekko_config" | grep -q 'enabled = false'
! grep -q 'PEKKO_QUERY_E2E_READ_HOOK' <<<"$pekko_config"
grep -q 'mountPath: /warehouse' <<<"$pekko_deployment"
grep -q 'readOnly: true' <<<"$pekko_deployment"
! grep -q 'mountPath: /results' <<<"$pekko_deployment"
test "$(grep -c 'port: 8091' <<<"$pekko_service")" -eq 1
! grep -q 'type: NodePort\|type: LoadBalancer' <<<"$pekko_service"
grep -q 'app.kubernetes.io/name: gateway-api' <<<"$pekko_policy"
grep -q 'app.kubernetes.io/name: gravitino' <<<"$pekko_policy"
grep -q 'port: 8090' <<<"$pekko_policy"
grep -q 'port: 53' <<<"$pekko_policy"
! grep -q 'app.kubernetes.io/name: postgresql' <<<"$pekko_policy"
grep -q 'GATEWAY_EXECUTION_PREVIEW_BACKEND: flink' <<<"$gateway_config"
grep -q 'PEKKO_ENABLED: "false"' <<<"$gateway_config"
grep -q 'PEKKO_QUERY_BASE_URL: http://pekko-query-server:8091' <<<"$gateway_config"
grep -q 'PEKKO_QUERY_EXECUTION_LEASE_DURATION: 90s' <<<"$gateway_config"
grep -q 'PEKKO_QUERY_EXECUTION_LEASE_RENEW_INTERVAL: 20s' <<<"$gateway_config"
grep -q 'PEKKO_QUERY_RECOVERY_BATCH_SIZE: "100"' <<<"$gateway_config"
grep -q 'PEKKO_QUERY_RECOVERY_INTERVAL_MS: "30000"' <<<"$gateway_config"

test -n "$rollback_stage1_gateway_config"
test -n "$rollback_stage1_gateway_deployment"
test -n "$rollback_stage1_pekko_deployment"
grep -q 'GATEWAY_EXECUTION_PREVIEW_BACKEND: flink' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_ENABLED: "true"' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_QUERY_BASE_URL: http://pekko-query-server:8091' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_QUERY_EXECUTION_LEASE_DURATION: 90s' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_QUERY_EXECUTION_LEASE_RENEW_INTERVAL: 20s' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_QUERY_RECOVERY_BATCH_SIZE: "100"' <<<"$rollback_stage1_gateway_config"
grep -q 'PEKKO_QUERY_RECOVERY_INTERVAL_MS: "30000"' <<<"$rollback_stage1_gateway_config"
grep -q 'name: PEKKO_QUERY_SERVICE_TOKEN' <<<"$rollback_stage1_gateway_deployment"
grep -q 'replicas: 1' <<<"$rollback_stage1_pekko_deployment"
test "$(grep -c '^kind: Secret$' "$rollback_stage1_rendered" || true)" -eq 0

test -n "$rollback_stage2_gateway_config"
test -n "$rollback_stage2_gateway_deployment"
test -n "$rollback_stage2_pekko_deployment"
grep -q 'GATEWAY_EXECUTION_PREVIEW_BACKEND: flink' <<<"$rollback_stage2_gateway_config"
grep -q 'PEKKO_ENABLED: "false"' <<<"$rollback_stage2_gateway_config"
! grep -q 'name: PEKKO_QUERY_SERVICE_TOKEN' <<<"$rollback_stage2_gateway_deployment"
grep -q 'replicas: 0' <<<"$rollback_stage2_pekko_deployment"
! grep -q 'name: PEKKO_QUERY_SERVICE_TOKEN' <<<"$rollback_stage2_pekko_deployment"
test "$(grep -c '^kind: Secret$' "$rollback_stage2_rendered" || true)" -eq 0
! rg -n 'task-10-compose-test-token|from-literal|token-value|bearer[[:space:]]' \
  "$rollback_stage1_dir" "$rollback_stage2_dir"

if rg -n 'your-registry|/opt/flink/lib/paimon-query-runner\.jar|kind:[[:space:]]+Secret|privileged:[[:space:]]+true' \
  --glob '!**/scripts/verify-deployment.sh' \
  "$repo_root/gateway-api/Dockerfile" \
  "$repo_root/query-runner/Dockerfile" \
  "$pekko_dockerfile" \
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

bash "$pekko_e2e_helpers_test"

echo "deployment static verification passed"
