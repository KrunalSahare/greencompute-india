"""GreenCompute India - LOCAL pipeline DAG (pandas engine; no Hadoop/Spark/Hive required).

generate_data >> validate_raw >> run_pipeline >> quality_checks >> prepare_dashboard

Airflow orchestrates; the processing is done by the project's Python modules (pipeline/*).
Trigger with config, e.g. {"facilities": 20, "years": 2, "seed": 7}. Schedule via env GC_SCHEDULE (cron/preset).
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_DIR = os.environ.get("GC_PROJECT_DIR", "/opt/greencompute")
if Path(PROJECT_DIR).exists():
    sys.path.insert(0, PROJECT_DIR)

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402

from pipeline import orchestration as orch  # noqa: E402

DEFAULT_ARGS = {
    "owner": "greencompute", "retries": 2, "retry_delay": timedelta(minutes=1),
    "on_failure_callback": orch.write_failure_record,
    **({"email": [os.environ["GC_ALERT_EMAIL"]], "email_on_failure": True} if os.environ.get("GC_ALERT_EMAIL") else {}),
}


def _params(context) -> dict:
    return {**orch.DEFAULT_PARAMS, **(context.get("params") or {})}


def generate_data(**context):
    return str(orch.ensure_dataset(_params(context)))


def validate_raw(**context):
    from pipeline.bronze import assert_valid_raw

    report = assert_valid_raw(orch.ensure_dataset(_params(context)))
    return {k: v["rows"] for k, v in report["datasets"].items()}


def run_pipeline(**context):
    from pipeline.run_local import run_pipeline as run

    p = _params(context)
    rep = run(orch.ensure_dataset(p), p["run_name"], fmt="auto", fail_on_quality=False)
    return rep["cleaning"]["rows_out"]


def quality_checks(**context):
    from common import config
    from pipeline.quality import assert_quality, run_quality_checks

    checks = run_quality_checks(config.GOLD_DIR)
    assert_quality(checks)
    return {s: sum(1 for c in checks if c["status"] == s) for s in ("pass", "warn", "fail")}


def prepare_dashboard(**context):
    from common import config
    from common.io import read_dataset
    import json

    catalog = json.loads((config.GOLD_DIR / "_catalog.json").read_text(encoding="utf-8"))
    for name in ("gold_daily_facility", "gold_monthly_facility", "gold_anomalies"):
        read_dataset(config.GOLD_DIR / name)  # fails the task if the dashboard could not load it
    return {"engine": catalog["engine"], "tables": len(catalog["tables"])}


with DAG(
    dag_id="greencompute_local_pipeline",
    description="Generate/ingest -> validate -> Bronze/Silver/Gold (pandas) -> quality checks -> dashboard outputs",
    start_date=datetime(2024, 1, 1),
    schedule=os.environ.get("GC_SCHEDULE") or None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params=dict(orch.DEFAULT_PARAMS),
    tags=["greencompute", "local"],
) as dag:
    t_generate = PythonOperator(task_id="generate_data", python_callable=generate_data)
    t_validate = PythonOperator(task_id="validate_raw", python_callable=validate_raw)
    t_run = PythonOperator(task_id="run_pipeline", python_callable=run_pipeline)
    t_quality = PythonOperator(task_id="quality_checks", python_callable=quality_checks)
    t_dash = PythonOperator(task_id="prepare_dashboard", python_callable=prepare_dashboard)
    t_generate >> t_validate >> t_run >> t_quality >> t_dash
