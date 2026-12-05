#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
e2e_script="$repo_root/infra/e2e/orbstack-pekko.sh"
fake_root="$(mktemp -d)"
fake_log="$fake_root/kubectl.log"
trap 'find "$fake_root" -depth -delete' EXIT

fake_kubectl="$fake_root/kubectl"
printf '%s\n' \
  '#!/usr/bin/env bash' \
  'set -eu' \
  'printf "%s\n" "$*" >>"$KUBECTL_FAKE_LOG"' \
  'if [[ "$*" == "config current-context" ]]; then' \
  '  printf "%s\n" "$KUBECTL_FAKE_CONTEXT"' \
  '  exit 0' \
  'fi' \
  'if [[ "$*" == *"get node orbstack"* ]]; then' \
  '  printf True' \
  '  exit 0' \
  'fi' \
  'if [[ "$*" == *"metadata.labels.paimon-gateway"* ]]; then' \
  '  printf "%s" "$KUBECTL_FAKE_OWNER_LABEL"' \
  '  exit 0' \
  'fi' \
  'if [[ "$*" == "--context orbstack get namespace paimon-gateway" ]]; then' \
  '  exit 0' \
  'fi' \
  'echo "unexpected fake kubectl call: $*" >&2' \
  'exit 97' >"$fake_kubectl"
chmod 700 "$fake_kubectl"

assert_no_cluster_actions() {
  if rg -n '(^| )(delete|apply|logs|exec|run|rollout|create|label)( |$)' "$fake_log"; then
    echo "guard failure performed a cluster action" >&2
    exit 1
  fi
}

: >"$fake_log"
if PATH="$fake_root:$PATH" KUBECTL_FAKE_LOG="$fake_log" \
  KUBECTL_FAKE_CONTEXT=wrong-cluster KUBECTL_FAKE_OWNER_LABEL=false \
  bash "$e2e_script" >/dev/null 2>&1; then
  echo "wrong-context guard unexpectedly succeeded" >&2
  exit 1
fi
assert_no_cluster_actions

: >"$fake_log"
if PATH="$fake_root:$PATH" KUBECTL_FAKE_LOG="$fake_log" \
  KUBECTL_FAKE_CONTEXT=orbstack KUBECTL_FAKE_OWNER_LABEL=false \
  bash "$e2e_script" >/dev/null 2>&1; then
  echo "unowned-namespace guard unexpectedly succeeded" >&2
  exit 1
fi
assert_no_cluster_actions
grep -q '^--context orbstack get node orbstack ' "$fake_log"
grep -q '^--context orbstack get namespace paimon-gateway$' "$fake_log"

echo "OrbStack context and namespace guard regression passed"
