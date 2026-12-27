#!/usr/bin/env bash
# HF-Harvester — start script (Linux / macOS)
# Creates a venv on first run, installs deps, then launches.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# {1} venv
if [[ ! -x venv/bin/python ]]; then
  echo "First run: creating virtual environment (venv/)"
  python3 -m venv venv
fi

# {2} deps
echo "Checking dependencies..."
venv/bin/python -m pip install --quiet --upgrade pip
venv/bin/python -m pip install --quiet -r requirements.txt

# {3} launch
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8346}"
echo "Launching HF-Harvester on http://${HOST}:${PORT}"
exec venv/bin/python app.py --host "$HOST" --port "$PORT"
