#!/bin/sh
# API plus all workers in one place: local development without Docker, or a single-container host.
# In production prefer docker-compose.yml, where each role scales on its own.
set -e
cd "$(dirname "$0")/.."
alembic upgrade head
python -m app.workers.run &
workers=$!
uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}" --no-access-log \
  --proxy-headers --forwarded-allow-ips "${FORWARDED_ALLOW_IPS:-127.0.0.1}" \
  --timeout-keep-alive 75 --timeout-graceful-shutdown 10 &
api=$!
trap 'kill -TERM $api $workers 2>/dev/null' TERM INT
# Stop both when either ends, so the host restarts a half-dead container.
while kill -0 $api 2>/dev/null && kill -0 $workers 2>/dev/null; do sleep 1; done
kill -TERM $api $workers 2>/dev/null || true
wait
