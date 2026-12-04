#!/usr/bin/env bash
# Run the demo driver against a running Edge Image Cache.
# Uses only the Python standard library, so system python3 is enough.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
export BASE_URL
exec "$PYTHON" "$ROOT/scripts/demo.py" "$@"
