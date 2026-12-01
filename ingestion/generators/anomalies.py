"""Configurable anomaly and data-fault injection with a ground-truth log.

Ground truth is written to a SEPARATE file (``anomaly_ground_truth.csv``); the readings
files contain no labels. That lets tests measure detection recall without leakage.
"""
from __future__ import annotations

from dataclasses import dataclass, replace

import numpy as np
import pandas as pd

GARBAGE_TIMESTAMPS = ["not-a-date", "2023-13-45 25:61:00", "", "1970-01-01 00:00:00", "31/12/2023 23:00"]


@dataclass(frozen=True)
class AnomalyConfig:
    enabled: bool = True
    scale: float = 1.0
    energy_spike_rate: float = 0.0004      # event starts per facility-hour
    cooling_fault_rate: float = 0.0004
    water_anomaly_rate: float = 0.0004
    sensor_fault_rate: float = 0.0006      # row-level
    unit_error_rate: float = 0.0002
    inconsistent_total_rate: float = 0.0003
    missing_rate: float = 0.002
    gap_rate: float = 0.0003               # gap starts; 3-24 consecutive hours
    duplicate_rate: float = 0.0005
    invalid_timestamp_rate: float = 0.0003

    def rate(self, name: str) -> float:
        return getattr(self, name) * self.scale if self.enabled else 0.0

    def with_scale(self, scale: float) -> "AnomalyConfig":
        return replace(self, scale=scale)


def _events(rng: np.random.Generator, n: int, rate: float, lo: int, hi: int) -> list[tuple[int, int]]:
    if rate <= 0:
        return []
    starts = np.flatnonzero(rng.random(n) < rate)
    return [(int(s), int(min(rng.integers(lo, hi + 1), n - s))) for s in starts]


def _gt(fid, ts_str, start, length, kind, magnitude) -> dict:
    return {"facility_id": fid, "start_ts": ts_str[start], "end_ts": ts_str[start + length - 1],
            "anomaly_type": kind, "magnitude": round(float(magnitude), 4), "hours": int(length)}


def apply_signal_anomalies(rng, cfg: AnomalyConfig, fid: str, cap: float, ts_str: np.ndarray, a: dict) -> list[dict]:
    """Mutates arrays in ``a`` (it, cooling, other, water). Returns ground-truth events."""
    n = len(ts_str)
    gt: list[dict] = []
    for start, length in _events(rng, n, cfg.rate("energy_spike_rate"), 1, 4):
        sl = slice(start, start + length)
        f = rng.uniform(1.3, 1.5)
        f_eff = np.minimum(f, 1.15 * cap / np.maximum(a["it"][sl], 1e-9))
        if f_eff.min() < 1.2:  # capacity-limited: not a meaningful spike for this facility
            continue
        for key in ("it", "cooling", "other", "water"):
            a[key][sl] = a[key][sl] * f_eff
        gt.append(_gt(fid, ts_str, start, length, "energy_spike", f_eff.mean()))
    for start, length in _events(rng, n, cfg.rate("cooling_fault_rate"), 3, 12):
        f = rng.uniform(1.8, 3.0)
        a["cooling"][start:start + length] *= f
        gt.append(_gt(fid, ts_str, start, length, "cooling_fault", f))
    for start, length in _events(rng, n, cfg.rate("water_anomaly_rate"), 3, 24):
        f = rng.uniform(3.0, 8.0)
        a["water"][start:start + length] *= f
        gt.append(_gt(fid, ts_str, start, length, "water_anomaly", f))
    return gt


def apply_row_anomalies(rng, cfg: AnomalyConfig, fid: str, ts_str: np.ndarray,
                        df: pd.DataFrame) -> tuple[pd.DataFrame, list[dict]]:
    """Row-level faults, missing hours/gaps and duplicates. Returns (frame, ground truth)."""
    n = len(df)
    gt: list[dict] = []
    if not cfg.enabled or cfg.scale <= 0:
        return df, gt

    drop = rng.random(n) < cfg.rate("missing_rate")
    for i in np.flatnonzero(drop):
        gt.append(_gt(fid, ts_str, int(i), 1, "missing_reading", 1))
    for start, length in _events(rng, n, cfg.rate("gap_rate"), 3, 24):
        drop[start:start + length] = True
        gt.append(_gt(fid, ts_str, start, length, "missing_reading", length))
    available = ~drop

    def pick(rate_name: str) -> np.ndarray:
        nonlocal available
        rows = np.flatnonzero((rng.random(n) < cfg.rate(rate_name)) & available)
        available = available.copy()
        available[rows] = False
        return rows

    df = df.copy()
    # sensor faults: negative / blank / sentinel in one column
    rows = pick("sensor_fault_rate")
    cols = ["it_kwh", "cooling_kwh", "water_litres", "temperature_c", "humidity_pct"]
    for i in rows:
        col = cols[int(rng.integers(0, len(cols)))]
        kind = int(rng.integers(0, 3))
        j = df.columns.get_loc(col)
        value = df.iat[i, j]
        if kind == 0:
            df.iat[i, j] = -abs(value) - 1.0
        elif kind == 1:
            df.iat[i, j] = np.nan
        else:
            df.iat[i, j] = -999.0 if col in ("temperature_c", "humidity_pct") else -1.0
        gt.append(_gt(fid, ts_str, int(i), 1, "sensor_fault", 1))
    # Wh reported instead of kWh
    rows = pick("unit_error_rate")
    for col in ("it_kwh", "cooling_kwh", "other_kwh", "total_kwh"):
        j = df.columns.get_loc(col)
        for i in rows:
            df.iat[i, j] = df.iat[i, j] * 1000.0
    for i in rows:
        gt.append(_gt(fid, ts_str, int(i), 1, "unit_error", 1000))
    # total not matching components
    rows = pick("inconsistent_total_rate")
    j = df.columns.get_loc("total_kwh")
    for i in rows:
        f = rng.uniform(0.6, 0.85) if rng.random() < 0.5 else rng.uniform(1.15, 1.4)
        df.iat[i, j] = round(df.iat[i, j] * f, 4)
        gt.append(_gt(fid, ts_str, int(i), 1, "inconsistent_total", f))
    # unparseable / implausible timestamps (the original hour is lost)
    rows = pick("invalid_timestamp_rate")
    j = df.columns.get_loc("timestamp")
    for i in rows:
        df.iat[i, j] = GARBAGE_TIMESTAMPS[int(rng.integers(0, len(GARBAGE_TIMESTAMPS)))]
        gt.append(_gt(fid, ts_str, int(i), 1, "invalid_timestamp", 1))
    dup_rows = pick("duplicate_rate")
    for i in dup_rows:
        gt.append(_gt(fid, ts_str, int(i), 1, "duplicate_reading", 1))

    df = df.loc[~drop]
    if len(dup_rows):
        df = pd.concat([df, df.loc[dup_rows]]).sort_index(kind="stable")
    return df.reset_index(drop=True), gt
