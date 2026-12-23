#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

PYTHON_BIN="python3"
if [[ -x ".venv/bin/python" ]]; then
    PYTHON_BIN=".venv/bin/python"
fi

echo "Starting VOD Orchestrator ($PYTHON_BIN)..."
exec "$PYTHON_BIN" orchestrateur.py
