#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
PORT="${PORT:-8785}"
echo "Starting A-Share Dividend Monitor at http://127.0.0.1:${PORT}"
exec python3 server.py --port "${PORT}"
