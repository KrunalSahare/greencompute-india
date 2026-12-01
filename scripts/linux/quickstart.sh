#!/usr/bin/env bash
# Generate the default dev dataset, run the pandas pipeline, open the dashboard.
set -euo pipefail
cd "$(dirname "$0")/../.."
PY="python"; [ -x .venv/bin/python ] && PY=".venv/bin/python"
$PY scripts/gcctl.py generate --facilities "${FACILITIES:-10}" --years "${YEARS:-2}" --seed 42 --name dev
$PY scripts/gcctl.py local-pipeline --run dev
[ "${NO_DASHBOARD:-0}" = "1" ] || $PY scripts/gcctl.py dashboard
