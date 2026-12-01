"""Gold layer (pandas engine): hourly -> daily -> monthly aggregation with sustainability metrics.

Ratios (PUE, WUE, CUE, shares) are ALWAYS recomputed from summed numerators/denominators.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from analytics import metrics
from common.schema import (GOLD_DAILY_FACILITY, GOLD_DAILY_WEATHER, GOLD_HOURLY_PROFILE, GOLD_MONTHLY_FACILITY)
from .cleaning import parse_timestamp

SUM_COLS = ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh",
            "cost_inr", "co2e_gross_kg", "co2e_kg"]
DIMS = ["facility_id", "city", "state", "cooling_type"]


def daily_facility(silver: pd.DataFrame) -> pd.DataFrame:
    out = silver.groupby(DIMS + ["reading_date"], sort=True, as_index=False).agg(
        hours=("ts", "size"), **{c: (c, "sum") for c in SUM_COLS},
        avg_temperature_c=("temperature_c", "mean"), avg_humidity_pct=("humidity_pct", "mean"))
    out["completeness_pct"] = out["hours"] / 24.0 * 100.0
    out = metrics.derive_ratio_columns(out)
    out["year"] = out["reading_date"].str.slice(0, 4).astype(int)
    out["month"] = out["reading_date"].str.slice(5, 7).astype(int)
    return out[GOLD_DAILY_FACILITY.all_names]


def _weighted_mean(df: pd.DataFrame, col: str, weight: str, by: list[str]) -> pd.Series:
    w = df[weight].where(df[col].notna())
    num = (df[col] * df[weight]).groupby([df[b] for b in by]).sum(min_count=1)
    den = w.groupby([df[b] for b in by]).sum(min_count=1)
    return num / den.where(den > 0)


def monthly_facility(daily: pd.DataFrame) -> pd.DataFrame:
    by = DIMS + ["year", "month"]
    d = daily.copy()
    g = d.groupby(by, sort=True)
    out = g.agg(days=("reading_date", "nunique"), hours=("hours", "sum"), **{c: (c, "sum") for c in SUM_COLS}).reset_index()
    for col, name in (("avg_temperature_c", "avg_temperature_c"), ("avg_humidity_pct", "avg_humidity_pct")):
        wm = _weighted_mean(d, col, "hours", by).rename(name).reset_index()
        out = out.merge(wm, on=by, how="left")
    dim = pd.to_datetime(dict(year=out["year"], month=out["month"], day=1)).dt.days_in_month
    out["completeness_pct"] = out["hours"] / (dim * 24.0) * 100.0
    out = metrics.derive_ratio_columns(out)
    return out[GOLD_MONTHLY_FACILITY.all_names]


def hourly_profile(silver: pd.DataFrame) -> pd.DataFrame:
    s = silver.assign(day_of_week=silver["ts"].dt.dayofweek + 1)
    out = s.groupby(["facility_id", "city", "day_of_week", "hour"], sort=True, as_index=False).agg(
        samples=("ts", "size"), avg_it_kwh=("it_kwh", "mean"), avg_cooling_kwh=("cooling_kwh", "mean"),
        avg_total_kwh=("total_kwh", "mean")).rename(columns={"hour": "hour_of_day"})
    out["pue"] = metrics.pue(out["avg_total_kwh"], out["avg_it_kwh"])
    return out[GOLD_HOURLY_PROFILE.column_names]


def daily_weather(weather: pd.DataFrame) -> pd.DataFrame:
    w = weather.copy()
    w["ts"] = parse_timestamp(w["timestamp"])
    w = w.dropna(subset=["ts"])
    for c in ("temperature_c", "humidity_pct"):
        w[c] = pd.to_numeric(w[c], errors="coerce")
    w["reading_date"] = w["ts"].dt.strftime("%Y-%m-%d")
    out = w.groupby(["city", "reading_date"], sort=True, as_index=False).agg(
        avg_temperature_c=("temperature_c", "mean"), min_temperature_c=("temperature_c", "min"),
        max_temperature_c=("temperature_c", "max"), avg_humidity_pct=("humidity_pct", "mean"))
    return out[GOLD_DAILY_WEATHER.column_names]


def rollup(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Re-aggregate any gold daily/monthly frame to coarser dimensions (dashboard + tests).

    Sums the additive columns and recomputes every ratio from those sums.
    """
    cols = [c for c in SUM_COLS + ["hours"] if c in df.columns]
    if not by:
        out = df[cols].sum().to_frame().T
    else:
        out = df.groupby(by, sort=True, as_index=False)[cols].sum()
    work = df.copy()
    for col in ("avg_temperature_c", "avg_humidity_pct"):
        if col in work.columns:
            if by:
                out = out.merge(_weighted_mean(work, col, "hours", by).rename(col).reset_index(), on=by, how="left")
            else:
                w = work["hours"].where(work[col].notna())
                out[col] = (work[col] * work["hours"]).sum() / w.sum() if w.sum() > 0 else np.nan
    return metrics.derive_ratio_columns(out)
