#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
live_script="$repo_root/infra/e2e/preview-export-cancel.sh"
test_root="$(mktemp -d)"
backend_pid=""
cleanup_test() {
  if [[ -n "$backend_pid" ]] && kill -0 "$backend_pid" >/dev/null 2>&1; then
    kill "$backend_pid" >/dev/null 2>&1 || true
    wait "$backend_pid" >/dev/null 2>&1 || true
  fi
  rm -rf "$test_root"
}
trap cleanup_test EXIT

fake_bin="$test_root/bin"
mkdir -p "$fake_bin"
http_log="$test_root/http-requests"
health_mode_file="$test_root/health-mode"
backend_port_file="$test_root/backend-port"
touch "$http_log"
printf '%s\n' ok >"$health_mode_file"

cat >"$test_root/http-server.py" <<'PY'
import json
import os
import socketserver
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

request_log = os.environ["E2E_GATE_HTTP_LOG"]
health_mode_file = os.environ["E2E_GATE_HEALTH_MODE_FILE"]
port_file = os.environ["E2E_GATE_BACKEND_PORT_FILE"]


class LoopbackServer(ThreadingHTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name = self.server_address[0]
        self.server_port = self.server_address[1]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    query_count = 0

    def log_message(self, *_args):
        return

    def record(self):
        with open(request_log, "a", encoding="utf-8") as stream:
            stream.write(f"{self.command}\t{self.path}\t{self.headers.get('Host', '')}\n")

    def send_json(self, status, value):
        data = json.dumps(value, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authorized(self):
        if self.headers.get("Authorization") != "Bearer test-access-token":
            self.send_json(401, {"error": "unauthorized"})
            return False
        return True

    def do_GET(self):
        self.record()
        if self.path == "/actuator/health/readiness":
            with open(health_mode_file, encoding="utf-8") as stream:
                healthy = stream.read().strip() == "ok"
            self.send_response(200 if healthy else 503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if not self.authorized():
            return
        if self.path == "/api/auth/me":
            self.send_json(200, {"tenantId": "tenant-test", "requesterId": "requester-test"})
        elif self.path == "/api/metadata/catalogs":
            self.send_json(200, [{"name": "sales"}])
        elif self.path == "/api/metadata/sales/schemas":
            self.send_json(200, [{"name": "reporting"}])
        elif self.path == "/api/metadata/sales/reporting/tables":
            self.send_json(200, [{"name": "orders"}])
        elif self.path == "/api/queries/preview-1/status":
            self.send_json(200, {"status": "FINISHED"})
        elif self.path == "/api/queries/export-1/status":
            self.send_json(200, {"status": "CANCELLED"})
        elif self.path == "/api/queries/preview-1/download":
            self.send_json(200, {"downloadUrl": "https://external.invalid/api/query-results/download?token=signed"})
        elif self.path == "/api/query-results/download?token=signed":
            data = b"id,name\n1,accepted\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/csv")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif self.path == "/api/audit?limit=100":
            self.send_json(200, [{"queryId": "preview-1"}, {"queryId": "export-1"}])
        else:
            self.send_json(404, {"error": "unexpected path"})

    def do_POST(self):
        self.record()
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        if self.path == "/api/auth/login":
            payload = json.loads(body)
            if payload != {"username": "test-user", "password": "test-password"}:
                self.send_json(401, {"error": "bad credentials"})
            else:
                self.send_json(200, {"accessToken": "test-access-token"})
            return
        if not self.authorized():
            return
        if self.path == "/api/queries":
            payload = json.loads(body)
            Handler.query_count += 1
            if Handler.query_count == 1 and payload.get("intent") == "PREVIEW":
                self.send_json(200, {"queryId": "preview-1"})
            elif Handler.query_count == 2 and payload.get("intent") == "EXPORT":
                self.send_json(200, {"queryId": "export-1"})
            else:
                self.send_json(400, {"error": "unexpected query"})
        elif self.path in {
            "/api/queries/preview-1/cancel",
            "/api/queries/export-1/cancel",
        }:
            self.send_json(200, {"status": "CANCELLED"})
        else:
            self.send_json(404, {"error": "unexpected path"})


server = LoopbackServer(("127.0.0.1", 0), Handler)
with open(port_file, "w", encoding="utf-8") as stream:
    stream.write(str(server.server_port))
server.serve_forever()
PY

cat >"$test_root/port-forward.py" <<'PY'
import os
import select
import socket
import sys

mode = os.environ.get("E2E_GATE_PORT_FORWARD_MODE", "normal")
backend_port = int(os.environ["E2E_GATE_BACKEND_PORT"])
pid_file = os.environ["E2E_GATE_PF_PID_FILE"]
with open(pid_file, "w", encoding="utf-8") as stream:
    stream.write(str(os.getpid()))

if mode == "exit-before-log":
    sys.exit(42)

listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
listener.listen(8)
local_port = listener.getsockname()[1]

if mode == "ambiguous-log":
    second_port = local_port + 1 if local_port < 65535 else local_port - 1
    print(f"Forwarding from 127.0.0.1:{local_port} -> 8080", flush=True)
    print(f"Forwarding from 127.0.0.1:{second_port} -> 8080", flush=True)
elif mode == "non-loopback-log":
    print(f"Forwarding from 0.0.0.0:{local_port} -> 8080", flush=True)
elif mode == "invalid-port-log":
    print("Forwarding from 127.0.0.1:70000 -> 8080", flush=True)
elif mode != "missing-log":
    print(f"Forwarding from 127.0.0.1:{local_port} -> 8080", flush=True)

if mode == "exit-after-log":
    sys.exit(43)

while True:
    client, _ = listener.accept()
    upstream = socket.create_connection(("127.0.0.1", backend_port), timeout=2)
    if mode == "exit-after-readiness":
        request = b""
        while b"\r\n\r\n" not in request:
            request += client.recv(65536)
        upstream.sendall(request)
        response = b""
        while b"\r\n\r\n" not in response:
            response += upstream.recv(65536)
        client.sendall(response)
        client.close()
        upstream.close()
        os._exit(0)
    sockets = [client, upstream]
    while sockets:
        readable, _, _ = select.select(sockets, [], [], 2)
        if not readable:
            continue
        for source in readable:
            data = source.recv(65536)
            if not data:
                sockets = []
                break
            target = upstream if source is client else client
            target.sendall(data)
    client.close()
    upstream.close()
PY

cat >"$fake_bin/kubectl" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'kubectl' >>"$E2E_GATE_CALL_LOG"
printf '\t%s' "$@" >>"$E2E_GATE_CALL_LOG"
printf '\n' >>"$E2E_GATE_CALL_LOG"

if (( $# == 5 )) && [[ "$1" == config && "$2" == get-contexts && "$3" == staging-cluster && "$4" == -o && "$5" == name ]]; then
  printf '%s\n' staging-cluster
elif (( $# == 7 )) && [[ "$1" == --context && "$2" == staging-cluster && "$3" == get && "$4" == namespace && "$5" == gateway-test && "$6" == -o && "$7" == name ]]; then
  printf '%s\n' namespace/gateway-test
elif (( $# == 9 )) && [[ "$1" == --context && "$2" == staging-cluster && "$3" == -n && "$4" == gateway-test && "$5" == get && "$6" == service && "$8" == -o ]]; then
  if [[ "$7" == missing-gateway ]]; then
    exit 44
  fi
  [[ "$7" == gateway-api ]] || exit 64
  printf '%s\n' 'http=8080'
elif (( $# == 9 )) && [[ "$1" == --context && "$2" == staging-cluster && "$3" == -n && "$4" == gateway-test && "$5" == port-forward && "$6" == --address && "$7" == 127.0.0.1 && "$8" == service/gateway-api && "$9" == :8080 ]]; then
  exec python3 "$E2E_GATE_PORT_FORWARD_HELPER"
else
  echo "unexpected kubectl invocation" >&2
  exit 64
fi
SH
chmod +x "$fake_bin/kubectl"

E2E_GATE_HTTP_LOG="$http_log" \
E2E_GATE_HEALTH_MODE_FILE="$health_mode_file" \
E2E_GATE_BACKEND_PORT_FILE="$backend_port_file" \
  python3 "$test_root/http-server.py" 2>"$test_root/http-server.err" &
backend_pid=$!
for _ in {1..500}; do
  [[ -s "$backend_port_file" ]] && break
  kill -0 "$backend_pid" >/dev/null 2>&1 || {
    echo "local HTTP server exited before binding" >&2
    exit 1
  }
  sleep 0.02
done
[[ -s "$backend_port_file" ]] || {
  echo "local HTTP server did not bind" >&2
  cat "$test_root/http-server.err" >&2
  exit 1
}
backend_port="$(<"$backend_port_file")"

common_live_env=(
  env
  LIVE_E2E=true
  E2E_KUBE_CONTEXT=staging-cluster
  E2E_NAMESPACE=gateway-test
  E2E_GATEWAY_SERVICE=gateway-api
  E2E_GATEWAY_SERVICE_PORT=8080
  E2E_FORWARD_TIMEOUT_SECONDS=2
  E2E_TIMEOUT_SECONDS=10
  E2E_USERNAME=test-user
  E2E_PASSWORD=test-password
  E2E_CATALOG=sales
  E2E_SCHEMA=reporting
  E2E_TABLE=orders
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=gateway-api:8080 actions=preview,export,cancel,audit'
)

case_dir=""
prepare_case() {
  local name="$1"
  case_dir="$test_root/case-$name"
  mkdir -p "$case_dir/tmp"
  : >"$test_root/external-calls"
  : >"$http_log"
  printf '%s\n' ok >"$health_mode_file"
}

assert_port_forward_stopped() {
  local pid_file="$case_dir/pf.pid"
  [[ -f "$pid_file" ]] || return 0
  local pid
  pid="$(<"$pid_file")"
  for _ in {1..40}; do
    kill -0 "$pid" >/dev/null 2>&1 || return 0
    sleep 0.025
  done
  echo "port-forward process $pid remained alive" >&2
  exit 1
}

assert_temp_clean() {
  if find "$case_dir/tmp" -mindepth 1 -print -quit | grep -q .; then
    echo "live script left temporary artifacts:" >&2
    find "$case_dir/tmp" -mindepth 1 -maxdepth 1 -print >&2
    exit 1
  fi
}

assert_no_post() {
  if grep -q $'^POST\t' "$http_log"; then
    echo "HTTP POST occurred before all live gates passed:" >&2
    cat "$http_log" >&2
    exit 1
  fi
}

assert_no_external_calls() {
  test ! -s "$test_root/external-calls" || {
    echo "unexpected external call:" >&2
    cat "$test_root/external-calls" >&2
    exit 1
  }
}

run_rejected() {
  local name="$1"
  local expected="$2"
  shift 2
  prepare_case "$name"
  local argument
  for argument in "$@"; do
    if [[ "$argument" == E2E_GATE_TEST_HEALTH_MODE=fail ]]; then
      printf '%s\n' fail >"$health_mode_file"
    fi
  done
  if env -i PATH="$fake_bin:$PATH" HOME="$case_dir" TMPDIR="$case_dir/tmp" NO_PROXY='*' \
      E2E_GATE_CALL_LOG="$test_root/external-calls" \
      E2E_GATE_HTTP_LOG="$http_log" \
      E2E_GATE_BACKEND_PORT="$backend_port" \
      E2E_GATE_PORT_FORWARD_HELPER="$test_root/port-forward.py" \
      E2E_GATE_PF_PID_FILE="$case_dir/pf.pid" "$@" \
      "$live_script" >"$case_dir/output" 2>&1; then
    echo "$name unexpectedly passed" >&2
    exit 1
  fi
  grep -Fq "$expected" "$case_dir/output" || {
    echo "$name did not report the expected refusal: $expected" >&2
    cat "$case_dir/output" >&2
    exit 1
  }
  assert_no_post
  assert_port_forward_stopped
  assert_temp_clean
}

run_rejected default-does-not-enter-live 'LIVE_E2E=true is required' env
assert_no_external_calls

for target in prod01-cluster production01-cluster PROD01-cluster; do
  run_rejected "context-$target" 'production-like context or namespace is forbidden' \
    "${common_live_env[@]}" E2E_KUBE_CONTEXT="$target"
  assert_no_external_calls
done

for target in gateway-prod01 gateway-production01 gateway-Production01; do
  run_rejected "namespace-$target" 'production-like context or namespace is forbidden' \
    "${common_live_env[@]}" E2E_NAMESPACE="$target"
  assert_no_external_calls
done

run_rejected empty-context 'E2E_KUBE_CONTEXT is required' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=
assert_no_external_calls
run_rejected empty-namespace 'E2E_NAMESPACE is required' \
  "${common_live_env[@]}" E2E_NAMESPACE=
assert_no_external_calls
run_rejected default-context 'empty/default context or namespace is forbidden' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=default
assert_no_external_calls
run_rejected default-namespace 'empty/default context or namespace is forbidden' \
  "${common_live_env[@]}" E2E_NAMESPACE=default
assert_no_external_calls
run_rejected context-without-nonprod-marker 'context and namespace must each contain an explicit nonproduction marker' \
  "${common_live_env[@]}" E2E_KUBE_CONTEXT=team-cluster
assert_no_external_calls
run_rejected namespace-without-nonprod-marker 'context and namespace must each contain an explicit nonproduction marker' \
  "${common_live_env[@]}" E2E_NAMESPACE=gateway
assert_no_external_calls
run_rejected arbitrary-url-refused 'GATEWAY_BASE_URL is not accepted in live mode' \
  "${common_live_env[@]}" GATEWAY_BASE_URL=https://gateway.invalid
assert_no_external_calls
run_rejected local-port-refused 'E2E_LOCAL_PORT is not accepted' \
  "${common_live_env[@]}" E2E_LOCAL_PORT=18080
assert_no_external_calls
run_rejected confirmation-mismatch 'LIVE_E2E_CONFIRM must exactly equal' \
  "${common_live_env[@]}" LIVE_E2E_CONFIRM=yes
assert_no_external_calls

run_rejected missing-service 'configured Gateway Service does not exist in context=staging-cluster namespace=gateway-test' \
  "${common_live_env[@]}" E2E_GATEWAY_SERVICE=missing-gateway \
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=missing-gateway:8080 actions=preview,export,cancel,audit'
run_rejected service-port-mismatch 'configured Gateway Service does not expose port 9090' \
  "${common_live_env[@]}" E2E_GATEWAY_SERVICE_PORT=9090 \
  LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=gateway-api:9090 actions=preview,export,cancel,audit'

run_rejected port-forward-failure 'Gateway Service port-forward exited before reporting a binding' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=exit-before-log
run_rejected missing-forward-log 'Gateway Service port-forward did not report a loopback binding within 2 seconds' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=missing-log
run_rejected ambiguous-forward-log 'Gateway Service port-forward reported an ambiguous loopback binding' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=ambiguous-log
run_rejected non-loopback-forward-log 'Gateway Service port-forward reported a non-loopback binding' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=non-loopback-log
run_rejected invalid-forward-port 'Gateway Service port-forward reported an invalid local port' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=invalid-port-log
run_rejected pid-exit-after-log 'Gateway Service port-forward exited' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=exit-after-log
test ! -s "$http_log"
run_rejected health-failure 'Gateway Service port-forward did not become healthy within 2 seconds' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=normal \
  E2E_GATE_TEST_HEALTH_MODE=fail
run_rejected pid-exit-after-readiness 'Gateway Service port-forward exited' \
  "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=exit-after-readiness
grep -q $'^GET\t/actuator/health/readiness\t' "$http_log"

prepare_case success
if ! env -i PATH="$fake_bin:$PATH" HOME="$case_dir" TMPDIR="$case_dir/tmp" NO_PROXY='*' \
    E2E_GATE_CALL_LOG="$test_root/external-calls" \
    E2E_GATE_HTTP_LOG="$http_log" \
    E2E_GATE_BACKEND_PORT="$backend_port" \
    E2E_GATE_PORT_FORWARD_HELPER="$test_root/port-forward.py" \
    E2E_GATE_PF_PID_FILE="$case_dir/pf.pid" \
    "${common_live_env[@]}" E2E_GATE_PORT_FORWARD_MODE=normal \
    "$live_script" >"$case_dir/output" 2>&1; then
  echo "complete live flow failed" >&2
  cat "$case_dir/output" >&2
  exit 1
fi
grep -Fq 'Live Preview/Export/cancel flow completed' "$case_dir/output"
assert_port_forward_stopped
assert_temp_clean

cat >"$case_dir/expected-kubectl" <<'EOF'
kubectl	config	get-contexts	staging-cluster	-o	name
kubectl	--context	staging-cluster	get	namespace	gateway-test	-o	name
kubectl	--context	staging-cluster	-n	gateway-test	get	service	gateway-api	-o	jsonpath={range .spec.ports[*]}{.name}{"="}{.port}{"\n"}{end}
kubectl	--context	staging-cluster	-n	gateway-test	port-forward	--address	127.0.0.1	service/gateway-api	:8080
EOF
cmp "$case_dir/expected-kubectl" "$test_root/external-calls"

cat >"$case_dir/expected-http" <<'EOF'
GET	/actuator/health/readiness
POST	/api/auth/login
GET	/api/auth/me
GET	/api/metadata/catalogs
GET	/api/metadata/sales/schemas
GET	/api/metadata/sales/reporting/tables
POST	/api/queries
GET	/api/queries/preview-1/status
GET	/api/queries/preview-1/download
GET	/api/query-results/download?token=signed
POST	/api/queries
POST	/api/queries/export-1/cancel
GET	/api/queries/export-1/status
GET	/api/audit?limit=100
POST	/api/queries/preview-1/cancel
POST	/api/queries/export-1/cancel
EOF
cut -f1-2 "$http_log" >"$case_dir/actual-http"
cmp "$case_dir/expected-http" "$case_dir/actual-http"
if awk -F '\t' '$3 !~ /^127[.]0[.]0[.]1:[0-9]+$/ { exit 1 }' "$http_log"; then
  :
else
  echo "an HTTP request bypassed the bound loopback port:" >&2
  cat "$http_log" >&2
  exit 1
fi

echo "live E2E gates fail closed; the complete flow owns one auto-assigned loopback port-forward"
