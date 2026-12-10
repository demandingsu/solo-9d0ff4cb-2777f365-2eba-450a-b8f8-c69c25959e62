#!/usr/bin/env bash
# Start the quench temperature recorder locally with the standard library only.
#
# Usage:
#   ./scripts/run_local.sh                 # defaults: port 8080, data ./data-local
#   PORT=9090 STAGING_MAX=8 ./scripts/run_local.sh
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

export HOST="${HOST:-0.0.0.0}"
export PORT="${PORT:-8080}"
export LISTEN_PORTS="${LISTEN_PORTS:-${PORT},8000}"
export DATA_DIR="${DATA_DIR:-$REPO_ROOT/data-local}"
export STAGING_MAX="${STAGING_MAX:-64}"
export INSTRUMENT_ID="${INSTRUMENT_ID:-quench-tank-1}"

mkdir -p "$DATA_DIR"

echo "[run_local] repo=$REPO_ROOT"
echo "[run_local] listen=${LISTEN_PORTS} data=${DATA_DIR} staging_max=${STAGING_MAX}"
exec python3 -m app.server
