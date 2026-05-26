#!/usr/bin/env bash
set -euo pipefail

# Smoke-test a real Gaggle Manager with multiple Worker processes using the
# example binary. This intentionally stays small enough for CI while exercising
# the operator-facing command line.

EXAMPLE="${EXAMPLE:-gaggle}"
WORKERS="${WORKERS:-2}"
USERS="${USERS:-2}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-60}"

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required for the local smoke-test HTTP server" >&2
  exit 1
fi

free_port() {
  python3 - <<'PY'
import socket

with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

GAGGLE_PORT="${GAGGLE_PORT:-$(free_port)}"
HTTP_PORT="${HTTP_PORT:-$(free_port)}"
LOG_DIR="${LOG_DIR:-$(mktemp -d -t goose-gaggle-smoke.XXXXXX)}"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      kill "${pid}" >/dev/null 2>&1 || true
    fi
  done
}
trap cleanup EXIT

wait_with_timeout() {
  local pid="$1"
  local timeout="$2"
  local elapsed=0

  while kill -0 "${pid}" >/dev/null 2>&1; do
    if [[ "${elapsed}" -ge "${timeout}" ]]; then
      echo "process ${pid} did not finish within ${timeout}s" >&2
      return 124
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done

  wait "${pid}"
}

echo "Building example ${EXAMPLE} with Gaggle support..."
cargo build --features gaggle --example "${EXAMPLE}"

echo "Starting local HTTP server on 127.0.0.1:${HTTP_PORT}..."
python3 - "${HTTP_PORT}" >"${LOG_DIR}/http.log" 2>&1 <<'PY' &
import http.server
import socketserver
import sys

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def do_POST(self):
        length = int(self.headers.get("content-length", "0"))
        if length:
            self.rfile.read(length)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, format, *args):
        return

with socketserver.TCPServer(("127.0.0.1", int(sys.argv[1])), Handler) as server:
    server.serve_forever()
PY
HTTP_PID="$!"
PIDS+=("${HTTP_PID}")

EXAMPLE_BIN="target/debug/examples/${EXAMPLE}"
COMMON_ARGS=(
  --no-websocket
  --no-telnet
  --no-print-metrics
)

echo "Starting Gaggle Manager on 127.0.0.1:${GAGGLE_PORT}..."
"${EXAMPLE_BIN}" \
  --manager \
  --expect-workers "${WORKERS}" \
  --manager-bind-host 127.0.0.1 \
  --manager-bind-port "${GAGGLE_PORT}" \
  --host "http://127.0.0.1:${HTTP_PORT}" \
  --users "${USERS}" \
  --iterations 1 \
  --gaggle-timeout 10 \
  "${COMMON_ARGS[@]}" \
  >"${LOG_DIR}/manager.log" 2>&1 &
MANAGER_PID="$!"
PIDS+=("${MANAGER_PID}")

sleep 1

for worker in $(seq 1 "${WORKERS}"); do
  echo "Starting Gaggle Worker ${worker}/${WORKERS}..."
  "${EXAMPLE_BIN}" \
    --worker \
    --manager-host 127.0.0.1 \
    --manager-port "${GAGGLE_PORT}" \
    "${COMMON_ARGS[@]}" \
    >"${LOG_DIR}/worker-${worker}.log" 2>&1 &
  PIDS+=("$!")
done

echo "Waiting for Gaggle Manager to complete..."
if ! wait_with_timeout "${MANAGER_PID}" "${TIMEOUT_SECONDS}"; then
  echo "Gaggle smoke test failed; logs are in ${LOG_DIR}" >&2
  exit 1
fi

echo "Gaggle smoke test passed; logs are in ${LOG_DIR}"
