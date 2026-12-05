#!/usr/bin/env bash

orbstack_download_with_protected_config() {
  if (( $# != 4 )); then
    echo "orbstack_download_with_protected_config requires config, URL, token, and output" >&2
    return 64
  fi

  local config_file="$1"
  local download_url="$2"
  local access_token="$3"
  local output_file="$4"
  local curl_exit=0

  chmod 600 "$config_file"
  printf '%s\n' \
    'silent' \
    'show-error' \
    'fail' \
    'max-time = 30' \
    "url = \"$download_url\"" \
    "header = \"Authorization: Bearer $access_token\"" \
    "output = \"$output_file\"" >"$config_file"

  curl --config "$config_file" || curl_exit=$?
  : >"$config_file"
  return "$curl_exit"
}
