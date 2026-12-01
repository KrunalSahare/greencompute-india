#!/usr/bin/env bash
# Verify the CORE pipeline (tests, generator, pandas pipeline, quality). Add "bigdata" to verify the Docker stack too.
set -uo pipefail
cd "$(dirname "$0")/../.."
PY="python"; [ -x .venv/bin/python ] && PY=".venv/bin/python"
fail=0
step() { echo; echo "=== $1 ==="; shift; if "$@"; then echo "PASS"; else echo "FAIL"; fail=1; fi; }
step "environment check" $PY scripts/gcctl.py env-check
step "pytest" $PY -m pytest -q
step "generate 10 facilities x 2 years" $PY scripts/gcctl.py generate --facilities 10 --years 2 --seed 42 --name verify
step "local pipeline" $PY scripts/gcctl.py local-pipeline --run verify
step "quality checks" $PY -m pipeline.quality
[ "${1:-}" = "bigdata" ] && step "big-data stack" $PY scripts/gcctl.py bigdata verify
exit $fail
