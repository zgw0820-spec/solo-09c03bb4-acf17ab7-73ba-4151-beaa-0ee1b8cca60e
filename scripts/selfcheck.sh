#!/usr/bin/env bash
# Canonical self-check for the Edge Image Cache project.
#
#   ./scripts/selfcheck.sh                      # use `python3`
#   PYTHON=/path/to/venv/bin/python ./scripts/selfcheck.sh
#
# Steps:
#   1. byte-compile all Python;
#   2. tests/test_unit.py  - OCI/digest, quota/eviction, pull/rollback wiring;
#   3. tests/selftest.py   - spawns the real uvicorn app on an ephemeral port,
#                            runs the full HTTP suite and scripts/demo.py.
#
# If the chosen interpreter lacks fastapi/uvicorn/httpx and `uv` is on PATH,
# a project-local .venv is created and requirements.txt installed into it.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON="${PYTHON:-python3}"

if ! "$PYTHON" -c "import fastapi, uvicorn, httpx" >/dev/null 2>&1; then
  UV_BIN="$(command -v uv || true)"
  if [ -z "$UV_BIN" ] && [ -x "$HOME/.local/bin/uv" ]; then
    UV_BIN="$HOME/.local/bin/uv"
  fi
  if [ -n "$UV_BIN" ]; then
    VENV="${VENV:-$ROOT/.venv}"
    echo "[selfcheck] $PYTHON lacks dependencies; creating $VENV with uv ($UV_BIN)"
    "$UV_BIN" venv "$VENV"
    "$UV_BIN" pip install --python "$VENV/bin/python" -r "$ROOT/requirements.txt"
    PYTHON="$VENV/bin/python"
  else
    echo "[selfcheck] $PYTHON lacks fastapi/uvicorn/httpx and uv is unavailable;" >&2
    echo "[selfcheck] install requirements.txt first (pip install -r requirements.txt)" >&2
    exit 3
  fi
fi

echo "[selfcheck] interpreter: $PYTHON"
"$PYTHON" -c "import fastapi, uvicorn, httpx; print('fastapi', fastapi.__version__, '| uvicorn', uvicorn.__version__, '| httpx', httpx.__version__)"

echo "[selfcheck] == compileall =="
"$PYTHON" -m compileall -q app scripts tests

echo "[selfcheck] == unit / in-process tests =="
"$PYTHON" tests/test_unit.py

echo "[selfcheck] == live HTTP self-test + narrated demo =="
"$PYTHON" tests/selftest.py

echo
echo "[selfcheck] ALL SELF-CHECKS PASSED"
