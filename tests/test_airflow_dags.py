"""Airflow DAG tests.

The DAG files are imported against a minimal STUB of the airflow package that records tasks and dependency edges.
This verifies our wiring (task ids, ordering, retries, idempotency settings, env-driven schedule) but NOT Airflow's
scheduler, serialization or operators - that requires real Airflow (see PROJECT_STATUS.md, UNTESTED).
The task functions the DAGs call (ensure_dataset, upload, quality gate, failure callback) are tested for real.
"""
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

import pytest

from common.hdfs import WebHDFS
from pipeline import orchestration as orch
from tests.fake_webhdfs import FakeHDFS
from tests.helpers import ROOT

DAG_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"


class _Op:
    def __init__(self, task_id, **kw):
        self.task_id, self.kw, self.upstream, self.downstream = task_id, kw, set(), set()
        if _Dag.current is not None:
            _Dag.current.tasks[task_id] = self

    def _link(self, other):
        for o in (other if isinstance(other, list) else [other]):
            self.downstream.add(o.task_id)
            o.upstream.add(self.task_id)
        return other

    def __rshift__(self, other):
        self._link(other)
        return other

    def __rrshift__(self, others):
        for o in others:
            o._link(self)
        return self


class _Dag:
    current = None

    def __init__(self, dag_id, **kw):
        self.dag_id, self.kw, self.tasks = dag_id, kw, {}

    def __enter__(self):
        _Dag.current = self
        return self

    def __exit__(self, *a):
        _Dag.current = None


def load_dag(name: str, env: dict | None = None):
    mods = {"airflow": types.ModuleType("airflow"), "airflow.operators": types.ModuleType("airflow.operators"),
            "airflow.operators.python": types.ModuleType("airflow.operators.python"),
            "airflow.operators.bash": types.ModuleType("airflow.operators.bash")}
    mods["airflow"].DAG = _Dag
    mods["airflow.operators.python"].PythonOperator = _Op
    mods["airflow.operators.python"].ShortCircuitOperator = _Op
    mods["airflow.operators.bash"].BashOperator = _Op
    saved = {k: sys.modules.get(k) for k in mods}
    old_env = {k: os.environ.get(k) for k in (env or {})}
    sys.modules.update(mods)
    os.environ.update(env or {})
    try:
        spec = importlib.util.spec_from_file_location(f"dag_{name}", DAG_DIR / f"{name}.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in saved.items():
            (sys.modules.__setitem__(k, v) if v is not None else sys.modules.pop(k, None))
        for k, v in old_env.items():
            (os.environ.__setitem__(k, v) if v is not None else os.environ.pop(k, None))


def edges(dag):
    return {(u, t) for t, op in dag.tasks.items() for u in op.upstream}


def test_local_dag_structure_and_dependencies():
    dag = load_dag("greencompute_local_pipeline").dag
    assert list(dag.tasks) == ["generate_data", "validate_raw", "run_pipeline", "quality_checks", "prepare_dashboard"]
    assert edges(dag) == {("generate_data", "validate_raw"), ("validate_raw", "run_pipeline"),
                          ("run_pipeline", "quality_checks"), ("quality_checks", "prepare_dashboard")}


def test_bigdata_dag_structure_and_parallel_branches():
    dag = load_dag("greencompute_bigdata_pipeline").dag
    assert set(dag.tasks) == {"generate_data", "validate_raw", "hdfs_upload", "spark_bronze", "spark_silver",
                              "silver_quality_gate", "spark_gold", "spark_anomalies", "hive_enabled", "hive_create_tables",
                              "hive_repair_partitions", "hive_smoke_query", "export_gold", "quality_checks", "prepare_dashboard"}
    e = edges(dag)
    chain = ["generate_data", "validate_raw", "hdfs_upload", "spark_bronze", "spark_silver", "silver_quality_gate"]
    assert all((a, b) in e for a, b in zip(chain, chain[1:]))
    assert {("silver_quality_gate", "spark_gold"), ("silver_quality_gate", "spark_anomalies")} <= e   # parallel
    assert {("spark_gold", "hive_enabled"), ("spark_anomalies", "hive_enabled"), ("hive_enabled", "hive_create_tables"),
            ("hive_create_tables", "hive_repair_partitions"), ("hive_repair_partitions", "hive_smoke_query")} <= e
    # Hive is optional: the export must not depend ONLY on Hive
    assert {("spark_gold", "export_gold"), ("spark_anomalies", "export_gold")} <= e
    assert ("export_gold", "quality_checks") in e and ("quality_checks", "prepare_dashboard") in e


def test_dags_are_configured_for_retries_idempotency_and_failure_status():
    for name in ("greencompute_local_pipeline", "greencompute_bigdata_pipeline"):
        dag = load_dag(name).dag
        assert dag.kw["default_args"]["retries"] >= 1 and dag.kw["default_args"]["retry_delay"]
        assert dag.kw["default_args"]["on_failure_callback"] is orch.write_failure_record
        assert dag.kw["catchup"] is False and dag.kw["max_active_runs"] == 1
        assert dag.kw["params"]["seed"] == 42


def test_schedule_is_configurable_and_default_is_manual():
    assert load_dag("greencompute_local_pipeline").dag.kw["schedule"] is None
    assert load_dag("greencompute_local_pipeline", {"GC_SCHEDULE": "@daily"}).dag.kw["schedule"] == "@daily"
    email = load_dag("greencompute_bigdata_pipeline", {"GC_ALERT_EMAIL": "ops@example.org"}).dag.kw["default_args"]
    assert email["email"] == ["ops@example.org"] and email["email_on_failure"] is True


def test_spark_tasks_submit_the_project_jobs_to_the_cluster_with_hdfs_paths():
    dag = load_dag("greencompute_bigdata_pipeline").dag
    for task, script in (("spark_bronze", "spark/ingestion/bronze_ingest.py"), ("spark_silver", "spark/transformations/silver_clean.py"),
                         ("spark_gold", "spark/transformations/gold_aggregate.py"), ("spark_anomalies", "spark/analytics/anomaly_detection.py")):
        cmd = dag.tasks[task].kw["bash_command"]
        assert "spark-submit" in cmd and script in cmd and "--master spark://spark-master:7077" in cmd
        assert "--base-uri hdfs://namenode:8020/greencompute" in cmd
        assert cmd.index("--conf") < cmd.index(script)        # spark-submit options precede the application file


def test_ensure_dataset_is_idempotent_and_regenerates_when_parameters_change():
    syn = ROOT / "syn_idem"
    params = {"run_name": "r", "facilities": 2, "years": 1, "seed": 3}
    out = orch.ensure_dataset(params, syn)
    stamp = (out / "data_provenance.json").read_text(encoding="utf-8")
    again = orch.ensure_dataset(params, syn)
    assert again == out and (out / "data_provenance.json").read_text(encoding="utf-8") == stamp
    orch.ensure_dataset({**params, "seed": 4}, syn)
    assert json.loads((out / "data_provenance.json").read_text(encoding="utf-8"))["config"]["seed"] == 4


def test_failure_callback_writes_a_clear_machine_readable_record():
    class TI:
        dag_id, task_id = "d", "t"
    path = orch.write_failure_record({"task_instance": TI(), "run_id": "r1", "exception": ValueError("boom")}, ROOT / "dq_fail")
    rec = json.loads(path.read_text(encoding="utf-8"))
    assert rec["status"] == "FAILED" and rec["task_id"] == "t" and "boom" in rec["exception"]


def test_silver_quality_gate_passes_and_fails_on_bad_stats():
    fs = FakeHDFS().start()
    try:
        c = WebHDFS(fs.url)
        base = "/greencompute/analytical/dq/silver_stats"
        fs.files[f"{base}/part-0.txt"] = json.dumps({"rows_in": 1000, "rows_out": 960, "rows_rejected": 20}).encode() + b"\n"
        fs.dirs.add(base)
        assert orch.check_silver_stats(c)["rows_out"] == 960
        fs.files[f"{base}/part-0.txt"] = json.dumps({"rows_in": 1000, "rows_out": 600, "rows_rejected": 300}).encode() + b"\n"
        with pytest.raises(RuntimeError, match="reject ratio"):
            orch.check_silver_stats(c)
        fs.files[f"{base}/part-0.txt"] = json.dumps({"rows_in": 10, "rows_out": 0, "rows_rejected": 0}).encode() + b"\n"
        with pytest.raises(RuntimeError, match="no rows"):
            orch.check_silver_stats(c)
    finally:
        fs.stop()
