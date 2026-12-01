"""Hive layer verification.

WHAT THIS PROVES: the DDL is generated from (and therefore consistent with) the schema that both pipeline
engines write; the analytical SQL is correct and runs against the REAL Gold tables produced by the pipeline
(loaded into SQLite); results are cross-checked against independent pandas calculations.
WHAT IT DOES NOT PROVE: that HiveServer2 accepts the HiveQL, or that Hive reads the Parquet files. That needs
the Docker stack (scripts/gcctl.py bigdata verify) and is tracked as UNTESTED in PROJECT_STATUS.md.
"""
import functools
import re
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from common.io import read_dataset
from common.schema import ALL_HIVE_TABLES, GOLD_TABLES
from pipeline import aggregation as ag
from pipeline.orchestration import split_sql_statements
from pipeline.run_local import run_pipeline
from scripts.generate_ddl import build_files
from tests.helpers import ROOT, dataset

ROOT_DIR = Path(__file__).resolve().parents[1]
KW = dict(facilities=4, days=420, seed=17, anomalies=True, anomaly_scale=3.0)


@functools.lru_cache(maxsize=1)
def gold_dir():
    data_dir = ROOT / "data_hive"
    run_pipeline(dataset("hive", **KW), "hive", data_dir, "csv")
    return data_dir / "processed" / "gold"


@functools.lru_cache(maxsize=1)
def conn():
    c = sqlite3.connect(":memory:")
    for name in GOLD_TABLES:
        read_dataset(gold_dir() / name).to_sql(name, c, index=False)
    return c


def run_query_file(name: str) -> list[pd.DataFrame]:
    text = (ROOT_DIR / "hive" / "queries" / name).read_text(encoding="utf-8")
    out = []
    for stmt in split_sql_statements(text):
        if stmt.upper().startswith("USE "):
            continue
        out.append(pd.read_sql_query(stmt, conn()))
    return out


def test_committed_ddl_is_up_to_date_with_the_schema():
    for rel, text in build_files().items():
        assert (ROOT_DIR / rel).read_text(encoding="utf-8") == text, f"{rel} is stale: run python scripts/generate_ddl.py"


def test_ddl_declares_every_table_with_the_right_partitioning():
    ddl = (ROOT_DIR / "hive/ddl/02_create_tables.sql").read_text(encoding="utf-8")
    repair = (ROOT_DIR / "hive/ddl/03_repair_partitions.sql").read_text(encoding="utf-8")
    for name, spec in ALL_HIVE_TABLES.items():
        block = ddl[ddl.index(f"`{name}`"):].split(";")[0]
        assert "CREATE EXTERNAL TABLE" in ddl and "STORED AS PARQUET" in block
        assert ("PARTITIONED BY (`year` INT, `month` INT)" in block) == bool(spec.partitions)
        assert (f"MSCK REPAIR TABLE `{name}`" in repair) == bool(spec.partitions)
        for col, htype, _ in spec.columns:
            assert f"`{col}` {htype.upper()}" in block
    assert "${hivevar:base}" in ddl  # location is injected, never hardcoded


def test_pandas_gold_output_matches_the_table_specs_exactly():
    """The same specs drive Hive DDL and the Spark job's column selection, so this ties all three together."""
    for name, spec in GOLD_TABLES.items():
        df = read_dataset(gold_dir() / name)
        assert list(df.columns) == spec.all_names, name


def test_every_hive_query_file_exists_and_covers_the_required_analyses():
    names = sorted(p.name for p in (ROOT_DIR / "hive/queries").iterdir())
    assert [n.split("_")[0] for n in names] == [f"q{i}" for i in range(1, 10)]
    assert "EXPLAIN DEPENDENCY" in (ROOT_DIR / "hive/queries/q9_partition_pruning.hql").read_text(encoding="utf-8")


@pytest.mark.parametrize("fname", ["q1_monthly_energy_by_facility.sql", "q2_top_energy_facilities.sql", "q3_avg_pue_by_city.sql",
                                   "q4_water_by_cooling_type.sql", "q5_carbon_trend.sql", "q6_renewable_share_by_month.sql",
                                   "q7_unusual_energy_patterns.sql", "q8_yoy_energy_change.sql"])
def test_each_query_executes_against_real_gold_output_and_returns_rows(fname):
    results = run_query_file(fname)
    assert results and len(results[0]) > 0


def test_q1_matches_the_monthly_table():
    q1 = run_query_file("q1_monthly_energy_by_facility.sql")[0]
    m = read_dataset(gold_dir() / "gold_monthly_facility")
    assert len(q1) == len(m)
    merged = q1.merge(m, on=["facility_id", "year", "month"], suffixes=("_q", ""))
    assert np.allclose(merged["total_kwh_q"], merged["total_kwh"].round(1))


def test_q2_ranks_facilities_by_total_energy():
    q2 = run_query_file("q2_top_energy_facilities.sql")[0]
    m = read_dataset(gold_dir() / "gold_monthly_facility")
    expected = m.groupby("facility_id")["total_kwh"].sum().sort_values(ascending=False)
    assert q2["facility_id"].tolist() == expected.index.tolist()
    assert q2["total_gwh"].iloc[0] == pytest.approx(expected.iloc[0] / 1e6, abs=5e-4)


def test_q3_and_q4_are_energy_weighted_ratios_that_match_pandas():
    daily = read_dataset(gold_dir() / "gold_daily_facility")
    q3 = run_query_file("q3_avg_pue_by_city.sql")[0].set_index("city")
    for _, r in ag.rollup(daily, ["city"]).iterrows():
        assert q3.loc[r["city"], "pue"] == pytest.approx(r["pue"], abs=5e-5)
    q4 = run_query_file("q4_water_by_cooling_type.sql")[0].set_index("cooling_type")
    for _, r in ag.rollup(daily, ["cooling_type"]).iterrows():
        assert q4.loc[r["cooling_type"], "wue_l_per_kwh"] == pytest.approx(r["wue"], abs=5e-5)
    assert q4["wue_l_per_kwh"].is_monotonic_decreasing


def test_q5_carbon_trend_and_month_over_month_change():
    q5 = run_query_file("q5_carbon_trend.sql")[0]
    m = read_dataset(gold_dir() / "gold_monthly_facility")
    assert q5["tco2e"].sum() == pytest.approx(m["co2e_kg"].sum() / 1000, abs=0.1 * len(q5))
    assert np.isnan(q5["change_vs_prev_month_t"].iloc[0])
    assert q5["change_vs_prev_month_t"].iloc[1] == pytest.approx(q5["tco2e"].iloc[1] - q5["tco2e"].iloc[0], abs=0.11)


def test_q6_renewable_share_is_a_percentage_matching_pandas():
    q6 = run_query_file("q6_renewable_share_by_month.sql")[0]
    m = read_dataset(gold_dir() / "gold_monthly_facility")
    assert q6["renewable_share_pct"].between(0, 100).all()
    first = m[(m.year == q6.year.iloc[0]) & (m.month == q6.month.iloc[0])]
    assert q6["renewable_share_pct"].iloc[0] == pytest.approx(first.renewable_kwh.sum() / first.total_kwh.sum() * 100, abs=0.01)


def test_q7_reports_anomaly_concentration():
    q7a = run_query_file("q7_unusual_energy_patterns.sql")[0]
    a = read_dataset(gold_dir() / "gold_anomalies")
    assert q7a["events"].sum() <= len(a) and q7a["events"].is_monotonic_decreasing
    assert q7a["events"].iloc[0] == a.groupby(["facility_id", "anomaly_type", "severity"]).size().max()


def test_q8_year_over_year_uses_the_same_calendar_month_of_the_previous_year():
    q8 = run_query_file("q8_yoy_energy_change.sql")[0]
    m = read_dataset(gold_dir() / "gold_monthly_facility")
    fid = m.facility_id.iloc[0]
    cur = m[(m.facility_id == fid) & (m.year == 2024) & (m.month == 1)].total_kwh.iloc[0]
    prev = m[(m.facility_id == fid) & (m.year == 2023) & (m.month == 1)].total_kwh.iloc[0]
    row = q8[(q8.facility_id == fid) & (q8.year == 2024) & (q8.month == 1)].iloc[0]
    assert row["prev_year_kwh"] == pytest.approx(prev, abs=0.06)
    assert row["yoy_pct"] == pytest.approx((cur / prev - 1) * 100, abs=0.01)
    first_year = q8[q8.year == 2023]
    assert first_year["yoy_pct"].isna().all()


def test_sql_statement_splitter_handles_comments_quotes_and_semicolons():
    sql = "-- c; not a statement\nUSE db;\nSELECT 'a;b' AS x, `y;z` FROM t; -- tail\nSELECT 2"
    assert split_sql_statements(sql) == ["USE db", "SELECT 'a;b' AS x, `y;z` FROM t", "SELECT 2"]
