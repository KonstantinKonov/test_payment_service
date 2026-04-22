#!/usr/bin/env bash
set -euo pipefail

echo "[api] Running alembic migrations..."
alembic upgrade head

echo "[api] Starting FastAPI on ${API_HOST:-0.0.0.0}:${API_PORT:-8000}..."
exec uvicorn app.api.main:app \
    --host "${API_HOST:-0.0.0.0}" \
    --port "${API_PORT:-8000}" \
    --no-access-log
