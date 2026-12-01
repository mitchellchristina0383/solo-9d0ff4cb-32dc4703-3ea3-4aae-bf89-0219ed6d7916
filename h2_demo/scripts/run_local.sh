#!/usr/bin/env bash
# Local (non-Docker) runner for environments without Docker.
# Usage: scripts/run_local.sh [venv-python]
set -euo pipefail
cd "$(dirname "$0")/.."

PY="${1:-python3}"
export H2_SAMPLE_DIR="${H2_SAMPLE_DIR:-$PWD/samples}"
export H2_DOWNLOAD_DIR="${H2_DOWNLOAD_DIR:-$PWD/downloads}"
export H2_SERVER_HOST=127.0.0.1
export H2_SERVER_PORT=9000

mkdir -p "$H2_SAMPLE_DIR" "$H2_DOWNLOAD_DIR"
"$PY" scripts/make_samples.py "$H2_SAMPLE_DIR"

"$PY" -m app.h2_server &
H2_PID=$!
FLASK_PID=""
cleanup() {
  [ -n "$FLASK_PID" ] && kill "$FLASK_PID" 2>/dev/null || true
  kill "$H2_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

for _ in $(seq 1 100); do
  if "$PY" -c "import socket,sys; socket.create_connection(('127.0.0.1',9000),1)" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

"$PY" -m flask --app app run --host 0.0.0.0 --port 8000 &
FLASK_PID=$!
wait "$FLASK_PID"
