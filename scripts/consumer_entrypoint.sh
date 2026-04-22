#!/usr/bin/env bash
set -euo pipefail

echo "[consumer] Starting payment processor..."
exec python -m app.workers.processor
