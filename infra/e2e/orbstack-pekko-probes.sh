#!/usr/bin/env bash

readonly ORBSTACK_RESULT_PROBE='set -eu
directory="$RESULT_DIRECTORY"
if [ -L "$directory" ]; then
  echo "result directory is a symlink: $directory" >&2
  exit 1
fi
if [ -e "$directory" ]; then
  test -d "$directory" || {
    echo "result path is not a directory: $directory" >&2
    exit 1
  }
  if [ -L "$directory/data.json" ] || [ -e "$directory/data.json" ]; then
    echo "unexpected published result: $directory/data.json" >&2
    exit 1
  fi
  if ! artifacts="$(find "$directory" -maxdepth 1 -name "*.part" -print -quit 2>&1)"; then
    echo "result artifact scan failed: $artifacts" >&2
    exit 1
  fi
  test -z "$artifacts" || {
    echo "unexpected partial result: $artifacts" >&2
    exit 1
  }
fi'

readonly ORBSTACK_MARKER_PROBE='set -eu
marker="$MARKER_PATH"
if [ -L "$marker" ]; then
  echo invalid-symlink
elif [ -f "$marker" ]; then
  echo present
elif [ -e "$marker" ]; then
  echo invalid-type
else
  echo absent
fi'

readonly ORBSTACK_DENIED_NETWORK_PROBE='output="$(wget -T 5 -S -O- "$1" 2>&1)"
status=$?
if [ "$status" -eq 0 ]; then
  echo unexpectedly-reachable >&2
  exit 42
fi
case "$output" in
  *"Connection refused"*) reason=connection-refused ;;
  *"timed out"*|*"Operation timed out"*) reason=timeout ;;
  *) echo "unexpected denied-probe failure: $output" >&2; exit 43 ;;
esac
printf "network-policy-blocked:%s\n" "$reason"'

validate_orbstack_marker_state() {
  case "$1" in
    present|absent) printf '%s\n' "$1" ;;
    *) return 1 ;;
  esac
}
