#!/usr/bin/env bash

remote_marker_state() {
  local marker="$1"
  local output
  if ! output="$("${compose[@]}" exec -T pekko-query-server sh -c '
    set -eu
    marker="$1"
    signal_dir=${marker%/*}
    if ! [ -d "$signal_dir" ] || ! [ -r "$signal_dir" ] || ! [ -x "$signal_dir" ]; then
      echo "marker signal directory is unavailable or inaccessible: $signal_dir" >&2
      exit 3
    fi
    if [ -L "$marker" ]; then
      echo "marker path must not be a symbolic link: $marker" >&2
      exit 4
    elif [ -f "$marker" ]; then
      printf "%s\n" present
    elif [ -e "$marker" ]; then
      echo "marker path exists but is not a regular file: $marker" >&2
      exit 4
    else
      printf "%s\n" absent
    fi
  ' sh "$marker")"; then
    return 1
  fi

  case "$output" in
    present|absent)
      printf '%s\n' "$output"
      ;;
    *)
      echo "marker probe returned invalid output: $output" >&2
      return 1
      ;;
  esac
}

remote_result_artifact_state() {
  local query_id="$1"
  local result_root="${2:-/results}"
  local find_command="${3:-find}"
  local output
  if ! output="$("${compose[@]}" exec -T gateway-api sh -c '
    set -eu
    query_id="$1"
    result_root="$2"
    find_command="$3"
    if ! [ -d "$result_root" ] || ! [ -r "$result_root" ] || ! [ -x "$result_root" ]; then
      echo "result root is unavailable or inaccessible: $result_root" >&2
      exit 3
    fi
    if ! matches="$("$find_command" "$result_root" -type f -path "*/$query_id/0/*" -print)"; then
      echo "result artifact scan failed for query $query_id" >&2
      exit 4
    fi
    if [ -z "$matches" ]; then
      printf "%s\n" absent
    else
      printf "%s\n%s\n" present "$matches"
    fi
  ' sh "$query_id" "$result_root" "$find_command")"; then
    return 1
  fi

  if [[ "$output" == "absent" ]]; then
    printf '%s\n' absent
  elif [[ "$output" == $'present\n'* && -n "${output#*$'\n'}" ]]; then
    printf '%s\n' "$output"
  else
    echo "result artifact probe returned invalid output: $output" >&2
    return 1
  fi
}

query_service_container_id() {
  local container_id
  if ! container_id="$("${compose[@]}" ps -q pekko-query-server)"; then
    return 1
  fi
  if [[ ! "$container_id" =~ ^[0-9a-f]{12,64}$ ]]; then
    echo "query-service container ID is missing or invalid: $container_id" >&2
    return 1
  fi
  printf '%s\n' "$container_id"
}

query_service_container_running_healthy() {
  local container_id="$1"
  local state_and_health
  if ! state_and_health="$(docker inspect --format \
    '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}missing{{end}}' \
    "$container_id")"; then
    return 1
  fi
  if [[ "$state_and_health" != "running|healthy" ]]; then
    echo "query-service container $container_id is not running and healthy: $state_and_health" >&2
    return 1
  fi
}
