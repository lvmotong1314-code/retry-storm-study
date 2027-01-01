#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

unset PYTHONPATH

VENV_DIR="${VENV_DIR:-.venv-reproduce}"
PYTHON="$VENV_DIR/bin/python"

echo "[1/4] Preparing the virtual environment"

if [[ ! -x "$PYTHON" ]]; then
    python3.12 -m venv "$VENV_DIR"
fi

"$PYTHON" --version

echo "[2/4] Installing dependencies"

"$PYTHON" -m pip install -r requirements.txt

"$PYTHON" -m pip check

echo "[3/4] Running tests"

"$PYTHON" -m pytest -q

echo "[4/4] Running the reproduction experiment"

PYTHONPATH=src "$PYTHON" -m retry_storm.reproduce