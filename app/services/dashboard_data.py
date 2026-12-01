"""Dashboard data service: loading, filtering and aggregation. Pure pandas - NO Streamlit/Plotly imports.

Keeping this layer free of UI code means processing logic is tested without a browser and the pages stay thin.
All ratios (PUE/WUE/CUE/shares) come from pipeline.aggregation.rollup, which recomputes them from sums.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from analytics import scenarios
from common import config
from common.io import read_dataset
from pipeline.aggregation import rollup

REQUIRED_TABLES = ["gold_daily_facility", "gold_monthly_facility", "gold_hourly_profile", "gold_daily_weather",
                   "gold_anomalies", "dim_facilities", "dim_emission_factors", "dim_tariffs"]
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


class DataNotFound(RuntimeError):
    """Raised with an actionable message when Gold tables are missing."""


@dataclass(frozen=True)
class Filters:
    cities: tuple
    facilities: tuple
    start: date
    end: date


@dataclass
class Data:
    tables: dict
    catalog: dict
    dq_report: dict | None
    cooling_model: dict | None
    provenance: dict | None
    gold_dir: Path


# ------------------------------------------------------------------------------ loading
def _read_json(path: Path) -> dict | None:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def gold_signature(gold_dir: Path) -> str:
    """Changes whenever the pipeline re-publishes Gold (used as a cache key)."""
    cat = Path(gold_dir) / "_catalog.json"
    return f"{cat.stat().st_mtime_ns}" if cat.exists() else "none"


def load_data(gold_dir: Path | None = None) -> Data:
    gold_dir = Path(gold_dir or config.GOLD_DIR)
    if not (gold_dir / "_catalog.json").exists():
        raise DataNotFound(
            f"No Gold data found at {gold_dir}. Generate and process data first:\n"
            "  python scripts/gcctl.py generate --facilities 10 --years 2\n"
            "  python scripts/gcctl.py local-pipeline")
    tables, missing = {}, []
    for name in REQUIRED_TABLES:
        try:
            tables[name] = read_dataset(gold_dir / name)
        except FileNotFoundError:
            missing.append(name)
    if missing:
        raise DataNotFound(f"Gold tables missing: {', '.join(missing)}. Re-run the pipeline.")
    daily = tables["gold_daily_facility"]
    daily["date"] = pd.to_datetime(daily["reading_date"])
    wx = tables["gold_daily_weather"]
    wx["date"] = pd.to_datetime(wx["reading_date"])
    catalog = _read_json(gold_dir / "_catalog.json") or {}
    prov = None
    data_dir = gold_dir.parent.parent  # <data_dir>/processed/gold -> <data_dir>; never the global default
    for root in (data_dir / "raw" / str(catalog.get("run", "")), data_dir / "synthetic" / str(catalog.get("run", ""))):
        prov = prov or _read_json(root / "data_provenance.json")
    return Data(tables, catalog, _read_json(gold_dir.parent / "dq" / "dq_report.json"),
                _read_json(gold_dir.parent / "dq" / "cooling_model.json"), prov, gold_dir)


# ------------------------------------------------------------------------------ filters
def date_bounds(daily: pd.DataFrame) -> tuple[date, date]:
    return daily["date"].min().date(), daily["date"].max().date()


def default_filters(tables: dict) -> Filters:
    daily = tables["gold_daily_facility"]
    lo, hi = date_bounds(daily)
    return Filters(tuple(sorted(daily["city"].unique())), tuple(sorted(daily["facility_id"].unique())), lo, hi)


def facility_options(tables: dict, cities) -> list[str]:
    fac = tables["dim_facilities"]
    return sorted(fac.loc[fac["city"].isin(cities), "facility_id"])


def filter_daily(daily: pd.DataFrame, f: Filters) -> pd.DataFrame:
    m = (daily["city"].isin(f.cities) & daily["facility_id"].isin(f.facilities)
         & (daily["date"] >= pd.Timestamp(f.start)) & (daily["date"] <= pd.Timestamp(f.end)))
    return daily[m]


def filter_anomalies(an: pd.DataFrame, f: Filters, types=None, severities=None) -> pd.DataFrame:
    t = pd.to_datetime(an["event_ts"])
    m = (an["city"].isin(f.cities) & an["facility_id"].isin(f.facilities)
         & (t >= pd.Timestamp(f.start)) & (t < pd.Timestamp(f.end) + pd.Timedelta(days=1)))
    if types:
        m &= an["anomaly_type"].isin(types)
    if severities:
        m &= an["severity"].isin(severities)
    out = an[m].copy()
    out["event_time"] = pd.to_datetime(out["event_ts"])
    return out


# ------------------------------------------------------------------------------ aggregations
def kpis(df: pd.DataFrame) -> dict:
    """Headline numbers for a filtered daily frame; empty selections give NaNs, never exceptions."""
    if df.empty:
        return {k: float("nan") for k in ("it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh",
                                          "cost_inr", "co2e_kg", "co2e_gross_kg", "pue", "wue", "cue", "cooling_share_pct",
                                          "renewable_share_pct")} | {"facilities": 0, "days": 0}
    r = rollup(df, []).iloc[0].to_dict()
    r["facilities"] = int(df["facility_id"].nunique())
    r["days"] = int(df["date"].nunique())
    return r


def with_period(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["period"] = pd.to_datetime(dict(year=out["year"], month=out["month"], day=1))
    return out.sort_values("period")


def monthly(df: pd.DataFrame, by: list[str] | None = None) -> pd.DataFrame:
    """Monthly roll-up of the FILTERED daily rows (so charts honour the chosen date range exactly)."""
    return with_period(rollup(df, (by or []) + ["year", "month"])) if not df.empty else pd.DataFrame()


def yearly(df: pd.DataFrame) -> pd.DataFrame:
    return rollup(df, ["year"]) if not df.empty else pd.DataFrame()


def by_dimension(df: pd.DataFrame, dim: str) -> pd.DataFrame:
    return rollup(df, [dim]).sort_values("total_kwh", ascending=False) if not df.empty else pd.DataFrame()


def facility_summary(df: pd.DataFrame, fac_dim: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    s = rollup(df, ["facility_id", "city", "cooling_type"])
    caps = fac_dim[["facility_id", "it_capacity_kw", "water_source", "latitude", "longitude", "tier"]]
    return s.merge(caps, on="facility_id", how="left").sort_values("total_kwh", ascending=False)


def load_heatmap(profile: pd.DataFrame, f: Filters, metric: str = "avg_total_kwh") -> pd.DataFrame:
    """weekday x hour matrix. Load metrics are summed across the selected facilities; PUE is energy-weighted."""
    p = profile[profile["facility_id"].isin(f.facilities) & profile["city"].isin(f.cities)]
    if p.empty:
        return pd.DataFrame()
    if metric == "pue":
        w = p.assign(tot=p["avg_total_kwh"] * p["samples"], it=p["avg_it_kwh"] * p["samples"])
        g = w.groupby(["day_of_week", "hour_of_day"])[["tot", "it"]].sum()
        val = (g["tot"] / g["it"]).rename("value")
    else:
        val = p.groupby(["day_of_week", "hour_of_day"])[metric].sum().rename("value")
    m = val.reset_index().pivot(index="day_of_week", columns="hour_of_day", values="value")
    m = m.reindex(index=range(1, 8), columns=range(24))
    m.index = WEEKDAYS
    return m


def water_by_source(df: pd.DataFrame, fac_dim: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["water_source", "water_litres", "facilities", "share_pct"])
    j = df.merge(fac_dim[["facility_id", "water_source"]], on="facility_id", how="left")
    g = j.groupby("water_source", as_index=False).agg(water_litres=("water_litres", "sum"), facilities=("facility_id", "nunique"))
    g["share_pct"] = g["water_litres"] / g["water_litres"].sum() * 100
    return g.sort_values("water_litres", ascending=False)


def cooling_vs_temperature(df: pd.DataFrame, bin_c: float = 1.5) -> pd.DataFrame:
    """Daily mean ambient temperature vs cooling energy per IT kWh, binned (energy-weighted) by cooling type."""
    d = df.dropna(subset=["avg_temperature_c"])
    d = d[d["it_kwh"] > 0]
    if d.empty:
        return pd.DataFrame()
    d = d.assign(temp_bin=np.floor(d["avg_temperature_c"] / bin_c) * bin_c + bin_c / 2)
    g = d.groupby(["cooling_type", "temp_bin"], as_index=False)[["cooling_kwh", "it_kwh"]].sum()
    g["cooling_per_it_kwh"] = g["cooling_kwh"] / g["it_kwh"]
    g["days"] = d.groupby(["cooling_type", "temp_bin"]).size().to_numpy()
    return g


def daily_drivers_correlation(df: pd.DataFrame) -> pd.DataFrame:
    d = df[df["it_kwh"] > 0].copy()
    d["cooling_per_it_kwh"] = d["cooling_kwh"] / d["it_kwh"]
    rows = []
    for name, g in [("all", d)] + list(d.groupby("cooling_type")):
        rows.append({"cooling_type": name, "r_temperature": g["cooling_per_it_kwh"].corr(g["avg_temperature_c"]),
                     "r_humidity": g["cooling_per_it_kwh"].corr(g["avg_humidity_pct"]), "days": len(g)})
    return pd.DataFrame(rows)


def anomaly_summary(an: pd.DataFrame) -> dict:
    if an.empty:
        return {"total": 0, "by_type": {}, "by_severity": {}}
    return {"total": int(len(an)), "by_type": an["anomaly_type"].value_counts().to_dict(),
            "by_severity": an["severity"].value_counts().to_dict()}


def anomaly_monthly_matrix(an: pd.DataFrame) -> pd.DataFrame:
    if an.empty:
        return pd.DataFrame()
    a = an.assign(period=an["event_time"].dt.to_period("M").dt.to_timestamp())
    return a.pivot_table(index="facility_id", columns="period", values="metric", aggfunc="count", fill_value=0)


def scenario_baseline(df: pd.DataFrame, label: str = "Selected scope") -> scenarios.Baseline | None:
    if df.empty or df["it_kwh"].sum() <= 0:
        return None
    return scenarios.baseline_from_frame(df, annualise_days=df["date"].nunique(), label=label)


def provenance_table(data: Data) -> pd.DataFrame:
    if data.provenance:
        return pd.DataFrame([{"dataset": k, "classification": v.get("data_source_class", "?"),
                              "rows": v.get("rows"), "description": v.get("description", "")}
                             for k, v in data.provenance["datasets"].items() if k != "anomaly_ground_truth"])
    return pd.DataFrame([{"dataset": "gold tables", "classification": data.catalog.get("data_classification", "unknown"),
                          "rows": None, "description": "Provenance manifest not found next to the data."}])


def verified_capacity(reference_dir: Path | None = None) -> pd.DataFrame | None:
    """Installed-capacity figures are shown ONLY if a verified, sourced file has been ingested by a connector."""
    path = Path(reference_dir or config.REFERENCE_DIR) / "verified_capacity.csv"
    if not path.exists():
        return None
    df = pd.read_csv(path)
    return df if {"geography", "installed_capacity_mw", "source", "source_url", "as_of"} <= set(df.columns) else None


def fmt_energy(kwh: float) -> str:
    if kwh is None or kwh != kwh:
        return "n/a"
    for div, unit in ((1e9, "TWh"), (1e6, "GWh"), (1e3, "MWh")):
        if abs(kwh) >= div:
            return f"{kwh / div:,.2f} {unit}"
    return f"{kwh:,.0f} kWh"


def fmt_num(x: float, digits: int = 2, suffix: str = "") -> str:
    return "n/a" if x is None or x != x else f"{x:,.{digits}f}{suffix}"
