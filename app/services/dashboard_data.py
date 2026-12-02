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
    # Cooling systems chosen in the sidebar (None = not filtered). The facility list is already narrowed to these
    # systems by the sidebar, so every table/chart filtered by ``facilities`` honours it; the field records the choice.
    cooling_types: tuple | None = None


@dataclass(frozen=True)
class ProvenanceLookup:
    """Outcome of looking for a data-provenance manifest (never fabricated; ``manifest`` is None when none is valid)."""
    manifest: dict | None
    path: str | None
    searched: tuple
    issue: str | None = None


@dataclass
class Data:
    tables: dict
    catalog: dict
    dq_report: dict | None
    cooling_model: dict | None
    provenance: dict | None
    gold_dir: Path
    provenance_lookup: ProvenanceLookup | None = None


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
    lookup = locate_provenance(gold_dir, catalog)
    return Data(tables, catalog, _read_json(gold_dir.parent / "dq" / "dq_report.json"),
                _read_json(gold_dir.parent / "dq" / "cooling_model.json"), lookup.manifest, gold_dir, lookup)


# ------------------------------------------------------------------------------ provenance
PROVENANCE_FILE = "data_provenance.json"
# Classification vocabulary used by ingestion/generators/provenance.py and ingestion/connectors/base.py.
DATA_CLASSES = ("measured", "publicly_reported", "estimated", "simulated", "sample_placeholder")


def validate_manifest(manifest) -> str | None:
    """Return None for a usable provenance manifest, otherwise the reason it cannot be used."""
    if not isinstance(manifest, dict):
        return "file is not a JSON object"
    datasets = manifest.get("datasets")
    if not isinstance(datasets, dict) or not datasets:
        return "no 'datasets' section"
    bad = [k for k, v in datasets.items() if not isinstance(v, dict) or v.get("data_source_class") not in DATA_CLASSES]
    return f"datasets without a valid data_source_class: {', '.join(sorted(bad))}" if bad else None


def locate_provenance(gold_dir: Path, catalog: dict) -> ProvenanceLookup:
    """Find a real ``data_provenance.json`` for this Gold export. An export catalog is NOT a provenance manifest.

    Searched, in order: a path the catalog names, next to the Gold tables, next to the processed layers, and the
    raw/synthetic run folder named by the catalog's ``run``. A catalog without ``run`` (for example the Spark/HDFS
    export) cannot be linked to a run folder, and no guess is made.
    """
    gold_dir = Path(gold_dir)
    data_dir = gold_dir.parent.parent  # <data_dir>/processed/gold -> <data_dir>; never the global default
    candidates: list[Path] = []
    named = catalog.get("provenance_manifest")
    if isinstance(named, str) and named:
        p = Path(named)
        candidates.append(p if p.is_absolute() else gold_dir / p)
    candidates += [gold_dir / PROVENANCE_FILE, gold_dir.parent / PROVENANCE_FILE]
    run = str(catalog.get("run") or "").strip()
    if run:
        candidates += [data_dir / "raw" / run / PROVENANCE_FILE, data_dir / "synthetic" / run / PROVENANCE_FILE]

    def show(p: Path) -> str:
        try:
            return p.relative_to(data_dir).as_posix()
        except ValueError:
            return str(p)

    searched, issues = [], []
    for p in candidates:
        searched.append(show(p))
        if not p.exists():
            continue
        manifest = _read_json(p)
        problem = validate_manifest(manifest)
        if problem is None:
            return ProvenanceLookup(manifest, show(p), tuple(searched), None)
        issues.append(f"{show(p)}: {problem}")
    return ProvenanceLookup(None, None, tuple(searched), "; ".join(issues) or None)


# ------------------------------------------------------------------------------ filters
def date_bounds(daily: pd.DataFrame) -> tuple[date, date]:
    return daily["date"].min().date(), daily["date"].max().date()


def default_filters(tables: dict) -> Filters:
    daily = tables["gold_daily_facility"]
    lo, hi = date_bounds(daily)
    return Filters(tuple(sorted(daily["city"].unique())), tuple(sorted(daily["facility_id"].unique())), lo, hi)


def facility_options(tables: dict, cities, cooling_types=None) -> list[str]:
    fac = tables["dim_facilities"]
    m = fac["city"].isin(cities)
    if cooling_types is not None:
        m &= fac["cooling_type"].isin(cooling_types)
    return sorted(fac.loc[m, "facility_id"])


def cooling_options(tables: dict, cities=None) -> list[str]:
    fac = tables["dim_facilities"]
    if cities is not None:
        fac = fac[fac["city"].isin(cities)]
    return sorted(fac["cooling_type"].dropna().unique())


def filter_daily(daily: pd.DataFrame, f: Filters) -> pd.DataFrame:
    m = (daily["city"].isin(f.cities) & daily["facility_id"].isin(f.facilities)
         & (daily["date"] >= pd.Timestamp(f.start)) & (daily["date"] <= pd.Timestamp(f.end)))
    if f.cooling_types is not None:
        m &= daily["cooling_type"].isin(f.cooling_types)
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


CLASS_LABELS = {"simulated": "Synthetic", "estimated": "Estimated", "publicly_reported": "Public reference",
                "measured": "Measured", "sample_placeholder": "Placeholder", "derived": "Derived metric",
                "unknown": "Unknown provenance"}


def class_label(cls: str | None) -> str:
    return CLASS_LABELS.get(str(cls or "unknown").lower(), "Unknown provenance")


def provenance_status(data: Data) -> dict:
    """What is and is not known about where the data came from.

    ``manifest_found`` is True only for a validated data_provenance.json. The export catalog contributes the
    engine/run/time it declares, which is useful metadata but is NOT per-dataset provenance.
    """
    lookup = data.provenance_lookup
    cat = data.catalog or {}
    return {
        "manifest_found": bool(data.provenance),
        "manifest_path": lookup.path if lookup else None,
        "searched": list(lookup.searched) if lookup else [],
        "issue": lookup.issue if lookup else None,
        "classes": ({k: v.get("data_source_class") for k, v in data.provenance["datasets"].items()
                     if k != "anomaly_ground_truth"} if data.provenance else {}),
        "catalog_classification": cat.get("data_classification"),
        "engine": cat.get("engine"), "run": cat.get("run"),
        "generator": (data.provenance or {}).get("generator"),
        "generated_at": (data.provenance or {}).get("generated_at_utc"),
    }


def data_freshness(data: Data) -> tuple[str, str] | None:
    """(value, source) describing when the Gold data was produced, or None when nothing real is available."""
    ts = (data.catalog or {}).get("finished_at_utc")
    if ts:
        return str(ts)[:16].replace("T", " ") + " UTC", "pipeline report"
    cat = Path(data.gold_dir) / "_catalog.json"
    if cat.exists():
        from datetime import datetime, timezone
        return datetime.fromtimestamp(cat.stat().st_mtime, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC"), "export file time"
    return None


def pipeline_funnel(data: Data) -> dict | None:
    """Silver cleaning counts from the pipeline's own quality report, or None when no report is available.

    ``unaccounted`` = rows_in - duplicates_removed - rows_rejected - rows_out; anything but 0 means the report is
    internally inconsistent and the dashboard says so instead of presenting the numbers as reconciled.
    """
    c = (data.dq_report or {}).get("cleaning")
    if not c or "rows_in" not in c or "rows_out" not in c:
        return None
    rows_in, out = int(c["rows_in"]), int(c["rows_out"])
    dups, rej = int(c.get("duplicates_removed", 0)), int(c.get("rows_rejected", 0))
    return {"rows_in": rows_in, "duplicates_removed": dups, "rows_rejected": rej, "rows_out": out,
            "unaccounted": rows_in - dups - rej - out}


def record_counts(data: Data, daily: pd.DataFrame | None = None) -> dict:
    """Row-count definitions used everywhere on the dashboard (one place, so every KPI means the same thing).

    * ``selection_hours``: valid hourly readings behind the current selection = sum of ``hours`` in the filtered
      Gold daily table (``hours`` is the number of Silver rows that produced each facility-day).
    * ``gold_hours_total``: the same sum over the WHOLE Gold table, regardless of filters.
    * ``silver_rows_out``: rows written by the Silver job according to its quality report (None if unavailable).
    * ``reconciled``: gold_hours_total == silver_rows_out; None when no quality report exists to compare against.
    """
    gold = data.tables["gold_daily_facility"]
    out = {"gold_hours_total": int(gold["hours"].sum()),
           "selection_hours": int(daily["hours"].sum()) if daily is not None and not daily.empty else 0,
           "facility_days": int(len(daily)) if daily is not None else 0}
    funnel = pipeline_funnel(data)
    out["silver_rows_out"] = funnel["rows_out"] if funnel else None
    out["reconciled"] = (out["gold_hours_total"] == funnel["rows_out"]) if funnel else None
    out["difference"] = (out["gold_hours_total"] - funnel["rows_out"]) if funnel else None
    return out


def previous_period(daily_all: pd.DataFrame, f: Filters) -> pd.DataFrame | None:
    """Same facilities over the equally long window immediately BEFORE the selected one, if the data covers it fully.

    Returns None when the earlier window is not entirely inside the data, so no comparison is ever extrapolated.
    """
    span = (pd.Timestamp(f.end) - pd.Timestamp(f.start)).days + 1
    prev_end = pd.Timestamp(f.start) - pd.Timedelta(days=1)
    prev_start = prev_end - pd.Timedelta(days=span - 1)
    if prev_start < daily_all["date"].min():
        return None
    prev = filter_daily(daily_all, Filters(f.cities, f.facilities, prev_start.date(), prev_end.date(), f.cooling_types))
    return prev if not prev.empty else None


def pct_change(new: float, old: float) -> float | None:
    if new is None or old is None or new != new or old != old or old == 0:
        return None
    return (new - old) / abs(old) * 100.0


def daily_series(df: pd.DataFrame) -> pd.DataFrame:
    """Per-day roll-up of the filtered rows (ratios recomputed from sums)."""
    return rollup(df, ["date"]).sort_values("date") if not df.empty else pd.DataFrame()


def peak_days(df: pd.DataFrame, n: int = 5) -> pd.DataFrame:
    """Highest-consumption days across the selected facilities (total energy summed per day)."""
    if df.empty:
        return pd.DataFrame()
    d = daily_series(df).nlargest(n, "total_kwh")
    return d[["date", "total_kwh", "it_kwh", "cooling_kwh", "pue"]]


def peak_hours(matrix: pd.DataFrame, n: int = 5) -> pd.DataFrame:
    """Highest weekday x hour cells of a load_heatmap() matrix."""
    if matrix is None or matrix.empty:
        return pd.DataFrame()
    s = matrix.stack().rename("value").reset_index()
    s.columns = ["weekday", "hour", "value"]
    return s.nlargest(n, "value").reset_index(drop=True)


def anomaly_monthly_counts(an: pd.DataFrame) -> pd.DataFrame:
    if an.empty:
        return pd.DataFrame(columns=["period", "severity", "events"])
    a = an.assign(period=an["event_time"].dt.to_period("M").dt.to_timestamp())
    return a.groupby(["period", "severity"], as_index=False).size().rename(columns={"size": "events"})


def anomaly_by_facility(an: pd.DataFrame) -> pd.DataFrame:
    if an.empty:
        return pd.DataFrame(columns=["facility_id", "severity", "events"])
    return an.groupby(["facility_id", "severity"], as_index=False).size().rename(columns={"size": "events"})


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
