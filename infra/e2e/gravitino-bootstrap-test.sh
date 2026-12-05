#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
bootstrap="$repo_root/infra/k8s-overlays/orbstack-pekko/gravitino-bootstrap.sh"
test_root="$(mktemp -d)"
trap 'rm -rf "$test_root"' EXIT

fake_curl="$test_root/fake-curl"
apply_patch_marker="$test_root/.paimon-gateway-fixture-v1"
touch "$apply_patch_marker"

cat >"$fake_curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

method=GET
output_file=""
payload=""
url=""
while (( $# > 0 )); do
  case "$1" in
    --request)
      method="$2"
      shift 2
      ;;
    --output)
      output_file="$2"
      shift 2
      ;;
    --data)
      payload="$2"
      shift 2
      ;;
    --header|--write-out|--connect-timeout|--max-time)
      shift 2
      ;;
    --silent|--show-error|--fail-with-body)
      shift
      ;;
    http://*)
      url="$1"
      shift
      ;;
    *)
      echo "unexpected fake curl argument: $1" >&2
      exit 64
      ;;
  esac
done

[[ -n "$output_file" ]]
[[ -n "$url" ]]

status=200
body='{"code":0}'
if [[ "$method" == POST ]]; then
  status="${FAKE_POST_STATUS:?}"
  printf '%s\t%s\t%s\n' "$method" "$url" "$payload" >>"${FAKE_REQUEST_LOG:?}"
elif [[ "$url" == */api/version ]]; then
  body='{"version":"1.2.0"}'
elif [[ "$url" == */api/metalakes/default/catalogs/local ]]; then
  body='{"code":0,"catalog":{"name":"local","type":"RELATIONAL","provider":"lakehouse-paimon","properties":{"catalog-backend":"filesystem","warehouse":"file:///warehouse"}}}'
elif [[ "$url" == */api/metalakes/default/catalogs/local/schemas ]]; then
  body='{"code":0,"names":["default"]}'
elif [[ "$url" == */api/metalakes/default/catalogs/local/schemas/default/tables ]]; then
  body='{"code":0,"identifiers":[{"name":"records"},{"name":"wide_records"}]}'
else
  echo "unexpected fake curl URL: $url" >&2
  exit 65
fi

printf '%s' "$body" >"$output_file"
printf '%s' "$status"
EOF
chmod 700 "$fake_curl"

run_bootstrap() {
  local post_status="$1"
  local request_log="$test_root/requests-$post_status.log"
  : >"$request_log"
  CURL_BIN="$fake_curl" \
    FAKE_POST_STATUS="$post_status" \
    FAKE_REQUEST_LOG="$request_log" \
    GRAVITINO_URL=http://gravitino.test:8090 \
    GRAVITINO_METALAKE=default \
    GRAVITINO_CATALOG=local \
    GRAVITINO_WAREHOUSE=file:///warehouse \
    PAIMON_WAREHOUSE_MARKER="$apply_patch_marker" \
    GRAVITINO_BOOTSTRAP_ATTEMPTS=1 \
    GRAVITINO_BOOTSTRAP_RETRY_SECONDS=0 \
    bash "$bootstrap"

  test "$(wc -l <"$request_log" | tr -d ' ')" -eq 2
  grep -Fq $'POST\thttp://gravitino.test:8090/api/metalakes\t' "$request_log"
  grep -Fq '"name":"default"' "$request_log"
  grep -Fq $'POST\thttp://gravitino.test:8090/api/metalakes/default/catalogs\t' "$request_log"
  grep -Fq '"name":"local"' "$request_log"
  grep -Fq '"type":"RELATIONAL"' "$request_log"
  grep -Fq '"provider":"lakehouse-paimon"' "$request_log"
  grep -Fq '"catalog-backend":"filesystem"' "$request_log"
  grep -Fq '"warehouse":"file:///warehouse"' "$request_log"
}

test -f "$bootstrap"
run_bootstrap 200
run_bootstrap 409

echo "Gravitino bootstrap contract passed: create and retained-state paths expose local.default fixture tables"
