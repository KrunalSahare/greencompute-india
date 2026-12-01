"""GreenCompute India - BIG DATA pipeline DAG: HDFS + Spark (+ Hive).

generate_data >> validate_raw >> hdfs_upload >> spark_bronze >> spark_silver >> silver_quality_gate
   >> [spark_gold, spark_anomalies] >> hive_enabled >> hive_create_tables >> hive_repair_partitions >> hive_smoke_query
   >> export_gold >> quality_checks >> prepare_dashboard

Airflow ORCHESTRATES: heavy lifting happens in Spark (distributed) and Hive/HDFS; Airflow only submits jobs
and checks results. Each stage is idempotent (HDFS overwrite uploads, full-refresh Spark writes,
CREATE ... IF NOT EXISTS + MSCK REPAIR in Hive).

Optional stages are switched by environment variables:  GC_ENABLE_HIVE=false skips the Hive tasks.
Spark master: SPARK_MASTER_URL (default spark://spark-master:7077; use local[*] to run without a cluster).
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
from airflow.operators.bash import BashOperator  # noqa: E402
from airflow.operators.python import PythonOperator, ShortCircuitOperator  # noqa: E402

from common import config  # noqa: E402
from common.hdfs import client_from_env  # noqa: E402
from pipeline import orchestration as orch  # noqa: E402

SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT", "$SPARK_HOME/bin/spark-submit")
MASTER = config.SPARK_MASTER_URL
DEFAULT_ARGS = {
    "owner": "greencompute", "retries": 2, "retry_delay": timedelta(minutes=2),
    "on_failure_callback": orch.write_failure_record,
    **({"email": [os.environ["GC_ALERT_EMAIL"]], "email_on_failure": True} if os.environ.get("GC_ALERT_EMAIL") else {}),
}


def _params(context) -> dict:
    return {**orch.DEFAULT_PARAMS, **(context.get("params") or {})}


def spark_task(task_id: str, job: str, extra: list[str] | None = None) -> BashOperator:
    cmd = orch.spark_submit_command(job, project_dir=PROJECT_DIR, master=MASTER, spark_submit=SPARK_SUBMIT,
                                    base_uri=config.storage_base_uri(), extra=extra, conf=orch.spark_conf_args())
    return BashOperator(task_id=task_id, bash_command=" ".join(cmd), env={**os.environ, "PYTHONPATH": PROJECT_DIR},
                        append_env=True)


def generate_data(**context):
    return str(orch.ensure_dataset(_params(context)))


def validate_raw(**context):
    from pipeline.bronze import assert_valid_raw

    return {k: v["rows"] for k, v in assert_valid_raw(orch.ensure_dataset(_params(context)))["datasets"].items()}


def hdfs_upload(**context):
    return orch.hdfs_upload(client_from_env(), orch.ensure_dataset(_params(context)))["bytes"]


def silver_quality_gate(**context):
    return orch.check_silver_stats(client_from_env())


def hive_enabled() -> bool:
    return os.environ.get("GC_ENABLE_HIVE", "true").lower() not in ("false", "0", "no")


def _hive(file: str, variables=None, fetch=False):
    return orch.hive_execute_file(Path(PROJECT_DIR) / file, variables or {}, fetch=fetch)


def hive_create_tables(**context):
    _hive("hive/ddl/01_create_database.sql")
    _hive("hive/ddl/02_create_tables.sql", {"base": config.storage_base_uri()})


def hive_repair_partitions(**context):
    _hive("hive/ddl/03_repair_partitions.sql")


def hive_smoke_query(**context):
    rows = _hive("hive/queries/q3_avg_pue_by_city.sql", fetch=True)
    if not rows or not rows[-1]:
        raise RuntimeError("Hive query returned no rows: tables or partitions are not populated")
    return [list(map(str, r)) for r in rows[-1]]


def export_gold(**context):
    return orch.hdfs_export_gold(client_from_env(), config.GOLD_DIR)


def quality_checks(**context):
    from pipeline.quality import assert_quality, run_quality_checks

    checks = run_quality_checks(config.GOLD_DIR)
    assert_quality(checks)
    return {s: sum(1 for c in checks if c["status"] == s) for s in ("pass", "warn", "fail")}


def prepare_dashboard(**context):
    from common.io import read_dataset

    for name in ("gold_daily_facility", "gold_monthly_facility", "gold_anomalies"):
        read_dataset(config.GOLD_DIR / name)
    return "dashboard outputs ready"


with DAG(
    dag_id="greencompute_bigdata_pipeline",
    description="HDFS upload -> Spark Bronze/Silver/Gold/anomalies -> Hive tables -> export for the dashboard",
    start_date=datetime(2024, 1, 1),
    schedule=os.environ.get("GC_SCHEDULE") or None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params=dict(orch.DEFAULT_PARAMS),
    tags=["greencompute", "bigdata", "spark", "hive"],
) as dag:
    t_generate = PythonOperator(task_id="generate_data", python_callable=generate_data)
    t_validate = PythonOperator(task_id="validate_raw", python_callable=validate_raw)
    t_upload = PythonOperator(task_id="hdfs_upload", python_callable=hdfs_upload)
    t_bronze = spark_task("spark_bronze", "bronze")
    t_silver = spark_task("spark_silver", "silver")
    t_gate = PythonOperator(task_id="silver_quality_gate", python_callable=silver_quality_gate)
    t_gold = spark_task("spark_gold", "gold")
    t_anom = spark_task("spark_anomalies", "anomalies")
    t_hive_on = ShortCircuitOperator(task_id="hive_enabled", python_callable=hive_enabled, ignore_downstream_trigger_rules=False)
    t_hive_create = PythonOperator(task_id="hive_create_tables", python_callable=hive_create_tables)
    t_hive_repair = PythonOperator(task_id="hive_repair_partitions", python_callable=hive_repair_partitions)
    t_hive_smoke = PythonOperator(task_id="hive_smoke_query", python_callable=hive_smoke_query)
    t_export = PythonOperator(task_id="export_gold", python_callable=export_gold, trigger_rule="none_failed_min_one_success")
    t_quality = PythonOperator(task_id="quality_checks", python_callable=quality_checks)
    t_dash = PythonOperator(task_id="prepare_dashboard", python_callable=prepare_dashboard)

    t_generate >> t_validate >> t_upload >> t_bronze >> t_silver >> t_gate >> [t_gold, t_anom]
    [t_gold, t_anom] >> t_hive_on >> t_hive_create >> t_hive_repair >> t_hive_smoke
    [t_gold, t_anom] >> t_export
    t_hive_smoke >> t_export
    t_export >> t_quality >> t_dash
