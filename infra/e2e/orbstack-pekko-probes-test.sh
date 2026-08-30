#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=orbstack-pekko-probes.sh
source "$repo_root/infra/e2e/orbstack-pekko-probes.sh"
test_root="$(mktemp -d)"
trap 'find "$test_root" -depth -delete' EXIT

result_directory="$test_root/results"
mkdir "$result_directory"
RESULT_DIRECTORY="$result_directory" sh -c "$ORBSTACK_RESULT_PROBE"
touch "$result_directory/query.part"
if RESULT_DIRECTORY="$result_directory" sh -c "$ORBSTACK_RESULT_PROBE" >/dev/null 2>&1; then
  echo "partial result was accepted" >&2
  exit 1
fi
rm "$result_directory/query.part"
ln -s "$test_root/missing" "$result_directory/data.json"
if RESULT_DIRECTORY="$result_directory" sh -c "$ORBSTACK_RESULT_PROBE" >/dev/null 2>&1; then
  echo "result symlink was accepted" >&2
  exit 1
fi
rm "$result_directory/data.json"

fake_bin="$test_root/fake-bin"
mkdir "$fake_bin"
printf '%s\n' '#!/bin/sh' 'exit 42' >"$fake_bin/find"
chmod 700 "$fake_bin/find"
if PATH="$fake_bin:$PATH" RESULT_DIRECTORY="$result_directory" \
  sh -c "$ORBSTACK_RESULT_PROBE" >/dev/null 2>&1; then
  echo "find failure was accepted" >&2
  exit 1
fi

marker="$test_root/marker"
test "$(MARKER_PATH="$marker" sh -c "$ORBSTACK_MARKER_PROBE")" == "absent"
touch "$marker"
test "$(MARKER_PATH="$marker" sh -c "$ORBSTACK_MARKER_PROBE")" == "present"
rm "$marker"
ln -s "$test_root/target" "$marker"
test "$(MARKER_PATH="$marker" sh -c "$ORBSTACK_MARKER_PROBE")" == "invalid-symlink"
if validate_orbstack_marker_state invalid-symlink >/dev/null; then
  echo "malformed marker response was accepted" >&2
  exit 1
fi

make_fake_wget() {
  local body="$1"
  printf '%s\n' '#!/bin/sh' "$body" >"$fake_bin/wget"
  chmod 700 "$fake_bin/wget"
}

make_fake_wget 'echo "wget: Connection refused" >&2; exit 1'
test "$(PATH="$fake_bin:$PATH" sh -c "$ORBSTACK_DENIED_NETWORK_PROBE" sh http://probe)" == \
  "network-policy-blocked:connection-refused"
make_fake_wget 'echo "wget: timed out" >&2; exit 1'
test "$(PATH="$fake_bin:$PATH" sh -c "$ORBSTACK_DENIED_NETWORK_PROBE" sh http://probe)" == \
  "network-policy-blocked:timeout"
make_fake_wget 'echo "wget: invalid option" >&2; exit 2'
if PATH="$fake_bin:$PATH" sh -c "$ORBSTACK_DENIED_NETWORK_PROBE" sh http://probe >/dev/null 2>&1; then
  echo "unexpected wget failure was accepted" >&2
  exit 1
fi
make_fake_wget 'echo OK; exit 0'
if PATH="$fake_bin:$PATH" sh -c "$ORBSTACK_DENIED_NETWORK_PROBE" sh http://probe >/dev/null 2>&1; then
  echo "reachable denied endpoint was accepted" >&2
  exit 1
fi

echo "OrbStack production probe payload regression passed"
