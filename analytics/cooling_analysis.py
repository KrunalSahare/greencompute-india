"""Exploratory cooling analysis: temperature response and driver correlations."""
from __future__ import annotations

import numpy as np
import pandas as pd


def temperature_response(df: pd.DataFrame, bin_c: float = 2.0) -> pd.DataFrame:
    """Cooling energy per IT kWh by cooling type and ambient-temperature bin (ratio of sums)."""
    d = df.dropna(subset=["temperature_c"]).copy()
    d["temp_bin"] = (np.floor(d["temperature_c"] / bin_c) * bin_c).astype(float)
    g = d.groupby(["cooling_type", "temp_bin"], as_index=False)[["cooling_kwh", "it_kwh"]].sum()
    cnt = d.groupby(["cooling_type", "temp_bin"]).size().rename("hours").reset_index()
    out = g.merge(cnt, on=["cooling_type", "temp_bin"])
    out["cooling_per_it_kwh"] = out["cooling_kwh"] / out["it_kwh"].where(out["it_kwh"] > 0)
    return out


def driver_correlations(df: pd.DataFrame) -> pd.DataFrame:
    """Pearson correlations of cooling intensity with its drivers, overall and by cooling type."""
    d = df[df["it_kwh"] > 0].copy()
    d["cooling_per_it_kwh"] = d["cooling_kwh"] / d["it_kwh"]
    rows = []
    for name, g in [("all", d)] + [(k, v) for k, v in d.groupby("cooling_type")]:
        rows.append({
            "cooling_type": name,
            "corr_cooling_intensity_vs_temperature": g["cooling_per_it_kwh"].corr(g["temperature_c"]),
            "corr_cooling_intensity_vs_humidity": g["cooling_per_it_kwh"].corr(g["humidity_pct"]),
            "corr_cooling_kwh_vs_it_kwh": g["cooling_kwh"].corr(g["it_kwh"]),
            "hours": len(g)})
    return pd.DataFrame(rows)
