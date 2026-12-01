#!/usr/bin/env bash
# Control the Docker big-data stack.  Usage: bash scripts/linux/bigdata.sh up|pipeline|verify|airflow|kafka|down|status [run]
set -euo pipefail
cd "$(dirname "$0")/../.."
PY="python"; [ -x .venv/bin/python ] && PY=".venv/bin/python"
RUN="${2:-dev}"
case "${1:-}" in
  up)       $PY scripts/gcctl.py up bigdata ;;
  pipeline) $PY scripts/gcctl.py bigdata pipeline --run "$RUN" ;;
  verify)   $PY scripts/gcctl.py bigdata verify ;;
  airflow)  $PY scripts/gcctl.py up bigdata orchestration ;;
  kafka)    $PY scripts/gcctl.py up kafka ;;
  down)     $PY scripts/gcctl.py down ;;
  status)   $PY scripts/gcctl.py status ;;
  *) echo "usage: $0 up|pipeline|verify|airflow|kafka|down|status [run]"; exit 2 ;;
esac
