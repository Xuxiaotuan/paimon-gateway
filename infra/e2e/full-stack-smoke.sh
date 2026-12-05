#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

if [[ "${LIVE_E2E:-}" == "true" ]]; then
  exec "$repo_root/infra/e2e/preview-export-cancel.sh"
fi

if [[ -x /usr/libexec/java_home ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi
java_version="$(java -version 2>&1 | head -n 1)"
[[ "$java_version" == *'17.'* ]] || {
  echo "Java 17 is required, found: $java_version" >&2
  exit 1
}

echo "Running deterministic local acceptance; no Docker or Kubernetes resources will be created."
mvn -f "$repo_root/gateway-api/pom.xml" clean verify
mvn -f "$repo_root/query-runner/pom.xml" clean verify
(cd "$repo_root/pekko-query-server" && sbt -batch clean test assembly verifyAssemblyContents)
mvn -f "$repo_root/gateway-api/pom.xml" verify -Dtest=FullProjectAcceptanceIT
npm --prefix "$repo_root/web" ci
npm --prefix "$repo_root/web" test -- --run
npm --prefix "$repo_root/web" run build
npm --prefix "$repo_root/web" --registry=https://registry.npmjs.org audit --omit=dev
"$repo_root/infra/scripts/verify-deployment.sh"
"$repo_root/infra/e2e/live-gates-test.sh"

gateway_jar="$repo_root/gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar"
runner_jar="$repo_root/query-runner/target/query-runner-1.0.0-SNAPSHOT.jar"
pekko_jar="$repo_root/pekko-query-server/target/scala-2.13/pekko-query-server-assembly-1.0.0.jar"
jar tf "$gateway_jar" | grep -q '^BOOT-INF/classes/'
jar tf "$runner_jar" | grep -q '^com/company/paimon/runner/QueryRunner.class$'
jar tf "$pekko_jar" | grep -q '^com/company/paimon/queryserver/Main\$.class$'

if rg -n -g '!full-stack-smoke.sh' -- \
    '-----BEGIN ([A-Z ]+ )?PRIVATE KEY-----|AKIA[0-9A-Z]{16}|Bearer[[:space:]]+eyJ|/Users/|/var/folders/' \
    "$repo_root/gateway-api/src" "$repo_root/query-runner/src" "$repo_root/pekko-query-server/src" "$repo_root/web/src" \
    "$repo_root/gateway-api/Dockerfile" "$repo_root/query-runner/Dockerfile" \
    "$repo_root/pekko-query-server/Dockerfile" "$repo_root/web/Dockerfile" "$repo_root/web/nginx.conf" "$repo_root/infra"; then
  echo "secret/token/local-path scan failed" >&2
  exit 1
fi
git -C "$repo_root" diff --check

echo "Deterministic local acceptance completed; live infrastructure remains unexecuted."
