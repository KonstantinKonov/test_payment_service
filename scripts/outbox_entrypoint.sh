#!/usr/bin/env bash
set -euo pipefail

echo "[outbox] Starting outbox publisher..."
exec python -m app.workers.outbox_publisher
