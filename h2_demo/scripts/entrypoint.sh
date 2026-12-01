#!/bin/sh
# Container entrypoint: prepare samples, start the h2 server, then serve Flask.
set -eu

: "${H2_SAMPLE_DIR:=/data/samples}"
: "${H2_DOWNLOAD_DIR:=/data/downloads}"
mkdir -p "$H2_SAMPLE_DIR" "$H2_DOWNLOAD_DIR"

python scripts/make_samples.py "$H2_SAMPLE_DIR"

python -m app.h2_server &
H2_PID=$!

# Wait until the h2 server accepts the local connection (max ~10 s).
i=0
until python -c "import socket; socket.create_connection(('127.0.0.1', ${H2_PORT:-9000}), 1)" 2>/dev/null
do
  i=$((i + 1))
  if [ "$i" -gt 100 ]; then
    echo "h2 server failed to start" >&2
    kill "$H2_PID" 2>/dev/null || true
    exit 1
  fi
  sleep 0.1
done

# Single worker: the H2Engine background thread lives inside this process.
exec gunicorn \
  --workers 1 --worker-class gthread --threads 8 \
  --bind 0.0.0.0:8000 --timeout 60 \
  app:app
