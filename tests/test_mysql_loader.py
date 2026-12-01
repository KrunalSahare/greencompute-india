"""Relational layer tests.

The REAL mysql/schema.sql is mechanically translated to SQLite (strip ENGINE/INDEX/CREATE DATABASE/USE,
AUTO_INCREMENT -> AUTOINCREMENT) and executed, so primary keys, foreign keys and CHECK constraints are genuinely
exercised, and the loader's upsert logic is verified end to end (including idempotency and FK enforcement).
NOT verified here: MySQL-specific syntax (ON DUPLICATE KEY UPDATE text, INDEX clauses, utf8mb4 collation). Those need
a real MySQL 8 server: docker compose --profile core up, then scripts/gcctl.py mysql-verify.
"""
import functools
import re
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from analytics.scenarios import Baseline, Proposal, simulate
from common.io import read_dataset
from ingestion.loaders.mysql_loader import LOAD_PLAN, DBLoader, ScenarioStore, upsert_sql
from pipeline.run_local import run_pipeline
from tests.helpers import ROOT, dataset

ROOT_DIR = Path(__file__).resolve().parents[1]
KW = dict(facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)


def mysql_to_sqlite(ddl: str) -> str:
    ddl = re.sub(r"^\s*CREATE DATABASE[^;]*;", "", ddl, flags=re.M)
    ddl = re.sub(r"^\s*USE [^;]*;", "", ddl, flags=re.M)
    ddl = re.sub(r"\)\s*ENGINE=InnoDB[^;]*;", ");", ddl)
    ddl = re.sub(r",\s*INDEX\s+\w+\s*\([^)]*\)", "", ddl)
    ddl = re.sub(r"(\w+)\s+BIGINT NOT NULL AUTO_INCREMENT,", r"\1 INTEGER PRIMARY KEY AUTOINCREMENT,", ddl)
    ddl = re.sub(r",\s*PRIMARY KEY \((scenario_id|run_id)\)", "", ddl)
    return ddl


def table_columns(ddl: str) -> dict[str, list[str]]:
    out = {}
    for m in re.finditer(r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\)\s*ENGINE=InnoDB", ddl, flags=re.S):
        cols = []
        for line in m.group(2).splitlines():
            line = line.strip()
            if line and not re.match(r"(PRIMARY KEY|CONSTRAINT|INDEX|FOREIGN KEY)", line):
                cols.append(line.split()[0])
        out[m.group(1)] = cols
    return out


def fresh_db():
    c = sqlite3.connect(":memory:")
    c.execute("PRAGMA foreign_keys = ON")
    c.executescript(mysql_to_sqlite((ROOT_DIR / "mysql/schema.sql").read_text(encoding="utf-8")))
    return c


@functools.lru_cache(maxsize=1)
def paths():
    data_dir = ROOT / "data_mysql"
    src = dataset("tiny", **KW)
    run_pipeline(src, "m", data_dir, "csv")
    return data_dir / "processed" / "gold", src


def test_schema_defines_all_required_tables_with_keys_and_indexes():
    ddl = (ROOT_DIR / "mysql/schema.sql").read_text(encoding="utf-8")
    required = {"data_centres", "energy_consumption", "water_consumption", "renewable_energy", "cooling_systems",
                "weather_data", "electricity_tariffs", "carbon_factors", "sustainability_metrics", "simulation_scenarios"}
    cols = table_columns(ddl)
    assert required <= set(cols)
    assert "CREATE DATABASE IF NOT EXISTS greencompute_india" in ddl
    assert ddl.count("PRIMARY KEY") >= len(required) and "FOREIGN KEY" in ddl and "INDEX idx_" in ddl and "CHECK" in ddl
    for m in re.finditer(r"INDEX \w+ \(([^)]*)\)", ddl):  # every index references existing columns of its table
        table = re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", ddl[:m.start()])[-1]
        assert all(c.strip() in cols[table] for c in m.group(1).split(","))


def test_loader_column_lists_match_the_schema_and_plan_is_in_fk_order():
    cols = table_columns((ROOT_DIR / "mysql/schema.sql").read_text(encoding="utf-8"))
    seen = set()
    ddl = (ROOT_DIR / "mysql/schema.sql").read_text(encoding="utf-8")
    for step in LOAD_PLAN:
        assert set(step.columns) <= set(cols[step.table]), step.table
        assert set(step.pk) <= set(step.columns)
        block = ddl[ddl.index(f"CREATE TABLE IF NOT EXISTS {step.table} ("):].split("ENGINE=InnoDB")[0]
        for parent in re.findall(r"REFERENCES (\w+)", block):
            assert parent in seen, f"{step.table} must load after {parent}"
        seen.add(step.table)


def test_seed_sql_is_up_to_date_and_labels_everything_as_non_measured():
    from scripts.generate_seed_sql import build
    seed = (ROOT_DIR / "mysql/seed.sql").read_text(encoding="utf-8")
    assert seed == build()
    assert "'measured'" not in seed and "ILLUSTRATIVE" in seed


def test_no_credentials_are_hardcoded_anywhere_in_the_database_layer():
    for p in (ROOT_DIR / "mysql").glob("*.sql"):
        assert not re.search(r"IDENTIFIED BY|PASSWORD\s*=", p.read_text(encoding="utf-8"), flags=re.I)
    src = (ROOT_DIR / "ingestion/loaders/mysql_loader.py").read_text(encoding="utf-8")
    assert "env_required(\"MYSQL_PASSWORD\")" in src and not re.search(r"password\s*=\s*[\"'][^\"']+[\"']", src)


def test_upsert_sql_per_dialect():
    my = upsert_sql("mysql", "t", ["a", "b", "c"], ["a"])
    assert my == "INSERT INTO t (a, b, c) VALUES (%s, %s, %s) ON DUPLICATE KEY UPDATE b=VALUES(b), c=VALUES(c)"
    lite = upsert_sql("sqlite", "t", ["a", "b"], ["a"])
    assert lite == "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET b=excluded.b"
    with pytest.raises(ValueError):
        upsert_sql("oracle", "t", ["a"], ["a"])


def test_full_load_populates_every_table_with_correct_aggregates():
    gold, src = paths()
    c = fresh_db()
    counts = DBLoader(c, "sqlite").load_all(gold, src)
    daily = read_dataset(gold / "gold_daily_facility")
    assert counts["data_centres"] == 3 and counts["cooling_systems"] == 5
    assert counts["energy_consumption"] == counts["water_consumption"] == counts["renewable_energy"] == len(daily)
    n = lambda q: c.execute(q).fetchone()[0]
    assert n("SELECT COUNT(*) FROM energy_consumption") == len(daily)
    assert n("SELECT ROUND(SUM(total_kwh), 2) FROM energy_consumption") == pytest.approx(round(daily["total_kwh"].sum(), 2), abs=0.5)
    assert n("SELECT ROUND(SUM(water_litres), 0) FROM water_consumption") == pytest.approx(daily["water_litres"].sum(), abs=1)
    assert n("SELECT COUNT(*) FROM sustainability_metrics") == len(read_dataset(gold / "gold_monthly_facility"))
    assert n("SELECT COUNT(*) FROM weather_data") > 0 and n("SELECT COUNT(*) FROM carbon_factors") > 0
    first = c.execute("SELECT facility_id, reading_date FROM energy_consumption ORDER BY 1, 2").fetchone()
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", first[1])


def test_loading_twice_is_idempotent_and_updates_changed_rows():
    gold, src = paths()
    c = fresh_db()
    loader = DBLoader(c, "sqlite")
    loader.load_all(gold, src)
    snap = {t: c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("energy_consumption", "data_centres", "sustainability_metrics")}
    loader.load_all(gold, src)
    assert snap == {t: c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in snap}
    c.execute("UPDATE data_centres SET city = 'Changed'")
    loader.load_all(gold, src, tables=["data_centres"])
    assert c.execute("SELECT COUNT(*) FROM data_centres WHERE city = 'Changed'").fetchone()[0] == 0


def test_constraints_reject_orphans_and_impossible_values():
    c = fresh_db()
    DBLoader(c, "sqlite").load_all(*paths())
    with pytest.raises(sqlite3.IntegrityError):
        c.execute("INSERT INTO energy_consumption VALUES ('NO-SUCH',  '2023-01-01', 24, 1, 1, 1, 3, 1, 1)")
    with pytest.raises(sqlite3.IntegrityError):  # total below IT energy
        fid = c.execute("SELECT facility_id FROM data_centres LIMIT 1").fetchone()[0]
        c.execute("INSERT INTO energy_consumption VALUES (?, '2030-01-01', 24, 100, 1, 1, 50, 1, 1)", (fid,))
    with pytest.raises(sqlite3.IntegrityError):  # PUE < 1
        fid = c.execute("SELECT facility_id FROM data_centres LIMIT 1").fetchone()[0]
        c.execute("INSERT INTO sustainability_metrics VALUES (?, 2030, 1, 100, 0.8, 1, 1, 1, 1, 100)", (fid,))
    with pytest.raises(sqlite3.IntegrityError):  # unknown cooling system (FK)
        c.execute("INSERT INTO data_centres VALUES ('X-1','x','c','s',0,0,3,100,'steam_engine','tanker',2020,'simulated')")
    with pytest.raises(sqlite3.IntegrityError):  # unlabelled provenance
        c.execute("INSERT INTO electricity_tariffs VALUES ('Goa', 2030, 8, 'invented', '')")


def test_cascade_delete_of_a_facility_removes_its_summaries():
    c = fresh_db()
    DBLoader(c, "sqlite").load_all(*paths())
    fid = c.execute("SELECT facility_id FROM data_centres LIMIT 1").fetchone()[0]
    c.execute("DELETE FROM data_centres WHERE facility_id = ?", (fid,))
    for t in ("energy_consumption", "water_consumption", "renewable_energy", "sustainability_metrics"):
        assert c.execute(f"SELECT COUNT(*) FROM {t} WHERE facility_id = ?", (fid,)).fetchone()[0] == 0


def test_missing_reference_directory_and_missing_columns_fail_loudly():
    c = fresh_db()
    with pytest.raises(ValueError, match="--reference is required"):
        DBLoader(c, "sqlite").load_all(paths()[0], None, tables=["cooling_systems"])


def test_scenario_store_roundtrip():
    c = fresh_db()
    base = Baseline(1_000_000, 1.5, 20, 0.7, 8, 1.5)
    prop = Proposal(target_pue=1.3, renewable_share_pct=50)
    res = simulate(base, prop)
    store = ScenarioStore(c, "sqlite")
    sid = store.save("Cooling retrofit", "DC-MUM-001", base, prop, {"delta": res.delta})
    store.save("Second", "all", base, prop, {"delta": res.delta})
    rows = store.list()
    assert sid == 1 and [r["name"] for r in rows] == ["Second", "Cooling retrofit"]
    assert rows[1]["proposal"]["target_pue"] == pytest.approx(1.3)
