#!/usr/bin/env bash
# One-time setup on Linux/macOS: venv + dependencies + .env.   Usage: bash scripts/linux/setup.sh [spark] [mysql] [kafka] [hive]
# STATUS: logic exercised in the authoring sandbox only for the pure-Python parts (no pip network access there).
set -euo pipefail
cd "$(dirname "$0")/../.."
PY="${PYTHON:-python3}"
"$PY" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' || { echo "Python 3.10+ required"; exit 1; }
[ -d .venv ] || "$PY" -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
for extra in "$@"; do python -m pip install -r "requirements-${extra}.txt"; done
[ -f .env ] || { cp .env.example .env; echo "Created .env - set MYSQL_ROOT_PASSWORD and MYSQL_PASSWORD for the 'core' Docker profile."; }
python scripts/gcctl.py env-check
echo "Next: source .venv/bin/activate && bash scripts/linux/verify.sh"
