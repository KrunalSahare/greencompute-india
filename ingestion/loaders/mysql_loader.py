"""Load dimensions and daily/monthly summaries into the relational database (MySQL; SQLite for tests).

Idempotent: every load is an UPSERT on the table's primary key, parents are loaded before children,
and re-running with the same data changes nothing.

    python -m ingestion.loaders.mysql_loader --gold data/processed/gold --reference data/synthetic/dev

Credentials come from environment variables / .env (MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PASSWORD,
MYSQL_DATABASE). Nothing is hardcoded.
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from common import config
from common.io import read_dataset
from common.logging_setup import configure_logging, get_logger

log = get_logger("mysql_loader")


class TableLoad:
    def __init__(self, table: str, pk: list[str], columns: list[str], source: str, rename: dict | None = None):
        self.table, self.pk, self.columns, self.source, self.rename = table, pk, columns, source, rename or {}

    @property
    def update_cols(self) -> list[str]:
        return [c for c in self.columns if c not in self.pk]


# Parents first (foreign-key order). ``source`` is a Gold table name, or 'raw:<dataset>' for landed raw data.
LOAD_PLAN = [
    TableLoad("cooling_systems", ["cooling_type"],
              ["cooling_type", "description", "base_cooling_ratio", "ref_temp_c", "temp_coeff_per_c", "humidity_coeff",
               "water_l_per_it_kwh", "data_source"], "raw:cooling_systems"),
    TableLoad("carbon_factors", ["geography", "year"],
              ["geography", "year", "ef_kgco2e_per_kwh", "unit", "source", "source_url", "data_class", "verified", "notes"],
              "dim_emission_factors"),
    TableLoad("electricity_tariffs", ["state", "year"], ["state", "year", "tariff_inr_per_kwh", "data_source", "notes"],
              "dim_tariffs"),
    TableLoad("data_centres", ["facility_id"],
              ["facility_id", "facility_name", "city", "state", "latitude", "longitude", "tier", "it_capacity_kw",
               "cooling_type", "water_source", "commissioned_year", "data_source"], "dim_facilities"),
    TableLoad("energy_consumption", ["facility_id", "reading_date"],
              ["facility_id", "reading_date", "hours", "it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "cost_inr", "co2e_kg"],
              "gold_daily_facility"),
    TableLoad("water_consumption", ["facility_id", "reading_date"],
              ["facility_id", "reading_date", "water_litres", "wue"], "gold_daily_facility"),
    TableLoad("renewable_energy", ["facility_id", "reading_date"],
              ["facility_id", "reading_date", "renewable_kwh", "renewable_share_pct"], "gold_daily_facility"),
    TableLoad("weather_data", ["city", "weather_date"],
              ["city", "weather_date", "avg_temperature_c", "min_temperature_c", "max_temperature_c", "avg_humidity_pct"],
              "gold_daily_weather", rename={"reading_date": "weather_date"}),
    TableLoad("sustainability_metrics", ["facility_id", "year", "month"],
              ["facility_id", "year", "month", "total_kwh", "pue", "wue", "cue", "cooling_share_pct", "renewable_share_pct",
               "completeness_pct"], "gold_monthly_facility"),
]


def connect_mysql():
    """Connection from environment variables. Requires MYSQL_PASSWORD (no default)."""
    try:
        import pymysql  # type: ignore
    except ImportError as e:
        raise RuntimeError("PyMySQL is required: pip install -r requirements-mysql.txt") from e
    return pymysql.connect(host=config.MYSQL_HOST, port=config.MYSQL_PORT, user=config.env("MYSQL_USER", "greencompute"),
                           password=config.env_required("MYSQL_PASSWORD"), database=config.MYSQL_DATABASE,
                           charset="utf8mb4", autocommit=False)


def upsert_sql(dialect: str, table: str, columns: list[str], pk: list[str]) -> str:
    cols = ", ".join(columns)
    ph = "%s" if dialect == "mysql" else "?"
    values = ", ".join([ph] * len(columns))
    update = [c for c in columns if c not in pk]
    if dialect == "mysql":
        tail = "ON DUPLICATE KEY UPDATE " + ", ".join(f"{c}=VALUES({c})" for c in update) if update else ""
        return f"INSERT INTO {table} ({cols}) VALUES ({values}) {tail}".strip()
    if dialect == "sqlite":
        tail = (f"ON CONFLICT({', '.join(pk)}) DO UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in update)) if update \
            else f"ON CONFLICT({', '.join(pk)}) DO NOTHING"
        return f"INSERT INTO {table} ({cols}) VALUES ({values}) {tail}"
    raise ValueError(f"unsupported dialect {dialect!r}")


def _to_python_rows(df: pd.DataFrame) -> list[tuple]:
    obj = df.astype(object).where(df.notna(), None)
    rows = []
    for r in obj.itertuples(index=False, name=None):
        rows.append(tuple(v.item() if hasattr(v, "item") else v for v in r))
    return rows


class DBLoader:
    def __init__(self, conn, dialect: str = "mysql", batch_size: int = 2000):
        self.conn, self.dialect, self.batch_size = conn, dialect, batch_size

    def _frame(self, step: TableLoad, gold_dir: Path, reference_dir: Path | None) -> pd.DataFrame:
        if step.source.startswith("raw:"):
            if reference_dir is None:
                raise ValueError(f"--reference is required to load {step.table}")
            from pipeline.bronze import dataset_files

            files = dataset_files(Path(reference_dir), step.source[4:])
            df = read_dataset(files[0])
        else:
            df = read_dataset(Path(gold_dir) / step.source)
        df = df.rename(columns=step.rename)
        missing = [c for c in step.columns if c not in df.columns]
        if missing:
            raise ValueError(f"{step.table}: source {step.source} lacks columns {missing}")
        return df[step.columns]

    def upsert_frame(self, step: TableLoad, df: pd.DataFrame) -> int:
        sql = upsert_sql(self.dialect, step.table, step.columns, step.pk)
        rows = _to_python_rows(df)
        cur = self.conn.cursor()
        try:
            for i in range(0, len(rows), self.batch_size):
                cur.executemany(sql, rows[i:i + self.batch_size])
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()
        return len(rows)

    def load_all(self, gold_dir: Path, reference_dir: Path | None = None, tables: list[str] | None = None) -> dict[str, int]:
        counts: dict[str, int] = {}
        for step in LOAD_PLAN:
            if tables and step.table not in tables:
                continue
            df = self._frame(step, gold_dir, reference_dir)
            counts[step.table] = self.upsert_frame(step, df)
            log.info("loaded %-24s %9d rows", step.table, counts[step.table])
        return counts

    def record_run(self, engine: str, run_name: str, rows_in: int, rows_out: int, quality: str) -> None:
        ph = "%s" if self.dialect == "mysql" else "?"
        cur = self.conn.cursor()
        cur.execute(f"INSERT INTO pipeline_runs (engine, run_name, rows_in, rows_out, quality) VALUES ({ph},{ph},{ph},{ph},{ph})",
                    (engine, run_name, rows_in, rows_out, quality))
        self.conn.commit()
        cur.close()


class ScenarioStore:
    """Application-level persistence for saved simulator scenarios (used by the dashboard)."""

    def __init__(self, conn, dialect: str = "mysql"):
        self.conn, self.ph = conn, ("%s" if dialect == "mysql" else "?")

    def save(self, name: str, scope: str, baseline, proposal, result) -> int:
        payload = [json.dumps(asdict(x) if hasattr(x, "__dataclass_fields__") else x, default=float)
                   for x in (baseline, proposal, result)]
        cur = self.conn.cursor()
        cur.execute(f"INSERT INTO simulation_scenarios (name, scope, baseline_json, proposal_json, result_json) "
                    f"VALUES ({self.ph},{self.ph},{self.ph},{self.ph},{self.ph})", (name, scope, *payload))
        self.conn.commit()
        new_id = cur.lastrowid
        cur.close()
        return int(new_id)

    def list(self, limit: int = 50) -> list[dict]:
        cur = self.conn.cursor()
        cur.execute(f"SELECT scenario_id, name, scope, created_at, proposal_json FROM simulation_scenarios "
                    f"ORDER BY scenario_id DESC LIMIT {int(limit)}")
        rows = [{"scenario_id": r[0], "name": r[1], "scope": r[2], "created_at": str(r[3]), "proposal": json.loads(r[4])}
                for r in cur.fetchall()]
        cur.close()
        return rows


def main(argv=None) -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gold", default=str(config.GOLD_DIR))
    ap.add_argument("--reference", default=str(config.SYNTHETIC_DIR / config.DEFAULT_RUN_NAME),
                    help="directory containing cooling_systems.csv (raw / synthetic dataset)")
    ap.add_argument("--tables", default="", help="comma list; default all")
    ap.add_argument("--engine", default="pandas", choices=["pandas", "spark"])
    a = ap.parse_args(argv)
    conn = connect_mysql()
    try:
        loader = DBLoader(conn, "mysql")
        counts = loader.load_all(Path(a.gold), Path(a.reference), [t for t in a.tables.split(",") if t] or None)
        loader.record_run(a.engine, Path(a.reference).name, 0, counts.get("energy_consumption", 0), "loaded")
    finally:
        conn.close()
    print(json.dumps(counts, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
