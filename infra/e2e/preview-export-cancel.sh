#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
if [[ -x /usr/libexec/java_home ]]; then
  export JAVA_HOME=$(/usr/libexec/java_home -v 17)
  export PATH="$JAVA_HOME/bin:$PATH"
fi

mvn -f "$repo_root/gateway-api/pom.xml" test
mvn -f "$repo_root/query-runner/pom.xml" test
mvn -f "$repo_root/gateway-api/pom.xml" verify -Dtest=QueryLifecycleIT
