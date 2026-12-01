"""Spark jobs.

STATIC tests (run everywhere) enforce the distributed-processing rules.
PARITY tests need pyspark + a Java runtime. They are SKIPPED in the authoring sandbox (no pyspark, no network), so the
Spark code is UNTESTED there. On your machine:  pip install -r requirements-spark.txt  then  python -m pytest tests/test_spark_jobs.py
They run every Spark job in local mode and require results identical to the tested pandas engine.
"""
import json
import re
import shutil
from pathlib import Path

import pandas as pd
import pytest

from common.io import read_dataset
from common.schema import GOLD_TABLES, RAW_DATASETS
from pipeline import aggregation as ag
from pipeline.bronze import dataset_files
from pipeline.cleaning import clean_readings
from tests.helpers import ROOT, dataset, load_raw

SPARK_DIR = Path(__file__).resolve().parents[1] / "spark"
KW = dict(facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)


# ----------------------------------------------------------------------------- static rules
import ast


def py_sources():
    return [p for p in SPARK_DIR.rglob("*.py") if p.name != "__init__.py"]


def calls(path: Path):
    """(kind, name) of every real call in the file; docstrings and comments cannot trigger these checks."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = node.func
            if isinstance(fn, ast.Attribute):
                yield "attr", fn.attr
            elif isinstance(fn, ast.Name):
                yield "name", fn.id
        if isinstance(node, ast.ImportFrom) and node.module == "pyspark.sql.functions":
            for alias in node.names:
                yield "import", alias.name


def test_no_topandas_and_no_python_udfs_in_spark_code():
    for p in py_sources():
        found = set(calls(p))
        assert ("attr", "toPandas") not in found, f"{p.name}: toPandas() would pull distributed data into driver memory"
        for bad in ("udf", "pandas_udf"):
            assert ("name", bad) not in found and ("attr", bad) not in found and ("import", bad) not in found, \
                f"{p.name}: Python UDFs defeat Spark's optimiser; use built-in functions"


def test_collect_is_only_used_on_tiny_aggregates():
    allowed = {"silver_clean.py": 1}  # collects reject-reason counts: at most 3 rows
    for p in py_sources():
        n = sum(1 for k, name in calls(p) if (k, name) == ("attr", "collect"))
        assert n <= allowed.get(p.name, 0), f"{p.name}: {n} collect() calls"


def test_every_job_is_a_runnable_script_with_main_and_shared_paths():
    jobs = ["ingestion/bronze_ingest.py", "transformations/silver_clean.py", "transformations/gold_aggregate.py",
            "analytics/anomaly_detection.py", "streaming/kafka_stream.py"]
    for j in jobs:
        text = (SPARK_DIR / j).read_text(encoding="utf-8")
        assert 'if __name__ == "__main__"' in text and "def main(" in text and "add_common_args" in text
        assert "sys.path.insert(0, str(Path(__file__).resolve().parents[2]))" in text   # works under spark-submit


def test_spark_silver_uses_the_same_rule_thresholds_and_flag_order_as_pandas():
    from common.dq_rules import FLAG_ORDER
    src = (SPARK_DIR / "transformations/silver_clean.py").read_text(encoding="utf-8")
    assert "assert list(flag_cols) == r.flag_order" in src
    for flag in FLAG_ORDER:
        assert f'"{flag}"' in src, f"flag {flag} missing from the Spark job"
    assert "common.dq_rules" in src and "SPARK_TIMESTAMP_FORMAT" in src


def test_spark_anomaly_job_reuses_the_shared_parameters():
    src = (SPARK_DIR / "analytics/anomaly_detection.py").read_text(encoding="utf-8")
    assert "from common.anomaly_params import" in src and "rowsBetween(-p.window, -1)" in src


def test_spark_modules_declare_all_four_layers_the_brief_requires():
    from common.config import LAYER_PATHS
    assert {"raw", "bronze", "silver", "gold"} <= set(LAYER_PATHS)
    assert LAYER_PATHS["raw"] != LAYER_PATHS["silver"] != LAYER_PATHS["gold"]


# ----------------------------------------------------------------------------- parity (needs pyspark + Java)
def _spark_available():
    pytest.importorskip("pyspark")
    pytest.importorskip("pyarrow")
    if shutil.which("java") is None:
        pytest.skip("Java runtime not found")


def _run_spark_pipeline(tag: str, fmt: str = "csv"):
    _spark_available()
    from spark.analytics import anomaly_detection as sp_anom
    from spark.common.paths import Paths
    from spark.common.session import get_spark
    from spark.ingestion import bronze_ingest
    from spark.transformations import gold_aggregate, silver_clean

    src = dataset("tiny", **{**KW, "fmt": fmt})
    base = ROOT / f"spark_{tag}"
    shutil.rmtree(base, ignore_errors=True)
    for ds in RAW_DATASETS:
        (base / "raw" / ds).mkdir(parents=True, exist_ok=True)
        for f in dataset_files(src, ds):
            shutil.copy2(f, base / "raw" / ds / f.name)
    paths = Paths(base.resolve().as_uri())
    spark = get_spark("gc-tests", "local[2]", {"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        bronze_ingest.run(spark, paths, fmt)
        stats = silver_clean.clean(spark, paths)
        gold_aggregate.run(spark, paths)
        sp_anom.run(spark, paths)
    finally:
        spark.stop()
    return base, stats


def _pandas_reference():
    r = load_raw(dataset("tiny", **KW))
    res = clean_readings(r["energy_readings"], r["facilities"], r["weather_hourly"], r["tariffs"], r["emission_factors"], r["cooling_systems"])
    daily = ag.daily_facility(res.silver)
    return res, daily, ag.monthly_facility(daily)


def test_bronze_keeps_every_raw_row_as_strings_with_ingest_metadata():
    base, _ = _run_spark_pipeline("bronze")
    b = read_dataset(base / "processed" / "bronze" / "energy_readings")
    assert len(b) == len(load_raw(dataset("tiny", **KW))["energy_readings"])
    assert {"_source_file", "_ingest_ts"} <= set(b.columns)


def test_spark_silver_counts_and_flags_equal_pandas():
    _, stats = _run_spark_pipeline("silver")
    res, _, _ = _pandas_reference()
    assert stats["rows_in"] == res.stats["rows_in"] and stats["rows_out"] == res.stats["rows_out"]
    assert stats["duplicates_removed"] == res.stats["duplicates_removed"]
    assert stats["rejects"] == {k: res.stats["rejects"].get(k, 0) for k in stats["rejects"]}
    assert stats["flags"] == res.stats["flags"]


def test_spark_gold_daily_and_monthly_equal_pandas_within_floating_point_tolerance():
    base, _ = _run_spark_pipeline("gold")
    _, daily, monthly = _pandas_reference()
    sd = read_dataset(base / "processed" / "analytical" / "gold" / "gold_daily_facility")
    key = ["facility_id", "reading_date"]
    a, b = daily.sort_values(key).reset_index(drop=True), sd.sort_values(key).reset_index(drop=True)
    assert list(sd.columns) == GOLD_TABLES["gold_daily_facility"].all_names
    assert a[key].equals(b[key])
    for c in ("it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh", "cost_inr", "co2e_kg", "pue", "wue", "cue", "hours"):
        assert b[c].to_numpy(float) == pytest.approx(a[c].to_numpy(float), rel=1e-9), c
    sm = read_dataset(base / "processed" / "analytical" / "gold" / "gold_monthly_facility")
    mk = ["facility_id", "year", "month"]
    ma, mb = monthly.sort_values(mk).reset_index(drop=True), sm.sort_values(mk).reset_index(drop=True)
    for c in ("total_kwh", "pue", "avg_temperature_c", "completeness_pct", "days"):
        assert mb[c].to_numpy(float) == pytest.approx(ma[c].to_numpy(float), rel=1e-9), c


def test_spark_hourly_profile_weather_and_dims_match_pandas_and_specs():
    base, _ = _run_spark_pipeline("profile")
    g = base / "processed" / "analytical" / "gold"
    for name, spec in GOLD_TABLES.items():
        assert list(read_dataset(g / name).columns) == spec.all_names, name
    res, _, _ = _pandas_reference()
    prof_p = ag.hourly_profile(res.silver).sort_values(["facility_id", "day_of_week", "hour_of_day"]).reset_index(drop=True)
    prof_s = read_dataset(g / "gold_hourly_profile").sort_values(["facility_id", "day_of_week", "hour_of_day"]).reset_index(drop=True)
    assert prof_s["avg_total_kwh"].to_numpy(float) == pytest.approx(prof_p["avg_total_kwh"].to_numpy(float), rel=1e-9)
    assert (prof_s["day_of_week"] == prof_p["day_of_week"]).all()  # ISO weekday mapping is identical


def test_spark_anomalies_match_the_pandas_detector():
    base, _ = _run_spark_pipeline("anom")
    from analytics.anomaly_detection import detect_anomalies
    res, _, _ = _pandas_reference()
    p = detect_anomalies(res.silver)
    s = read_dataset(base / "processed" / "analytical" / "gold" / "gold_anomalies")
    kp = set(zip(p["facility_id"], p["event_ts"], p["anomaly_type"]))
    ks = set(zip(s["facility_id"], s["event_ts"], s["anomaly_type"]))
    assert len(kp) > 0 and len(kp & ks) / len(kp | ks) >= 0.99


def test_spark_output_is_partitioned_by_year_and_month_and_rerun_is_idempotent():
    base, s1 = _run_spark_pipeline("idem")
    silver = base / "processed" / "silver" / "silver_readings"
    assert sorted(p.name for p in silver.glob("year=*")) == ["year=2023"]
    assert sorted(p.name for p in (silver / "year=2023").glob("month=*")) == ["month=1", "month=2", "month=3"]
    before = read_dataset(base / "processed" / "analytical" / "gold" / "gold_daily_facility").sort_values(["facility_id", "reading_date"]).reset_index(drop=True)
    _, s2 = _run_spark_pipeline("idem")
    after = read_dataset(base / "processed" / "analytical" / "gold" / "gold_daily_facility").sort_values(["facility_id", "reading_date"]).reset_index(drop=True)
    pd.testing.assert_frame_equal(before, after)
    assert s1 == s2


def test_spark_reads_json_raw_input_too():
    base, stats = _run_spark_pipeline("json", fmt="json")
    res, _, _ = _pandas_reference()
    assert stats["rows_out"] == res.stats["rows_out"]
