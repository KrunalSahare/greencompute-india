"""Explainable statistical anomaly detection on Silver hourly readings.

Method (identical in the Spark job spark/analytics/anomaly_detection.py)
  For every facility and every hour-of-day, the baseline for an observation is the mean and
  sample standard deviation of the PREVIOUS up-to-``window`` observations at the same hour
  (about the previous week of days), requiring at least ``min_periods`` of them. Using the same
  hour of day removes the daily load cycle; excluding the current value prevents an anomaly from
  hiding itself.

      z = (x - baseline_mean) / max(baseline_std, floor_metric * |baseline_mean|)

  Monitored series                 anomaly_type        rule
    total_kwh                      energy_spike        z >= z_threshold
    cooling_kwh / it_kwh           cooling_anomaly     z >= z_threshold   (cooling per unit of IT load)
    water_litres / it_kwh          water_anomaly       z >= z_threshold
    PUE = total / IT               high_pue            z >= z_threshold OR PUE > pue_max
    hourly timeline per facility   missing_readings    gap of >= 1 consecutive missing hours

  Severity: critical z>=10; high z>=6 or PUE>pue_max; otherwise warning. Gaps: <=3h warning,
  4-12h high, >12h critical. Only UPWARD deviations are flagged (waste / failure); downward
  deviations such as outages appear as missing readings or are removed by validation.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from common.anomaly_params import DEFAULT_PARAMS, SERIES, AnomalyParams  # noqa: F401  (re-exported)
from common.schema import GOLD_ANOMALIES
from . import metrics



def _baseline(df: pd.DataFrame, col: str, p: AnomalyParams) -> tuple[pd.Series, pd.Series]:
    """Mean / sample std of the previous ``window`` same-hour observations (excludes current)."""
    keys = [df["facility_id"], df["hour"]]
    prev = df.groupby(keys)[col].shift(1)
    roll = prev.groupby(keys).rolling(p.window, min_periods=p.min_periods)
    mean = roll.mean().droplevel([0, 1]).reindex(df.index)
    std = roll.std().droplevel([0, 1]).reindex(df.index)
    return mean, std


def _severity(z: np.ndarray, pue_abs: np.ndarray, p: AnomalyParams) -> np.ndarray:
    return np.select([z >= p.z_critical, (z >= p.z_high) | pue_abs, z >= p.z_threshold],
                     ["critical", "high", "warning"], default="")


def detect_anomalies(silver: pd.DataFrame, params: AnomalyParams = DEFAULT_PARAMS) -> pd.DataFrame:
    p = params
    df = silver[["facility_id", "city", "ts", "hour", "it_kwh", "cooling_kwh", "total_kwh", "water_litres"]].copy()
    df = df.sort_values(["facility_id", "hour", "ts"]).reset_index(drop=True)
    df["pue"] = metrics.pue(df["total_kwh"], df["it_kwh"])
    df["cooling_ratio"] = metrics.pue(df["cooling_kwh"], df["it_kwh"])  # safe ratio helper
    df["water_per_it_kwh"] = metrics.wue(df["water_litres"], df["it_kwh"])
    out = []
    for kind, col in SERIES:
        mean, std = _baseline(df, col, p)
        eff = np.maximum(std.to_numpy(), p.floor_for(col) * np.abs(mean.to_numpy()))
        with np.errstate(invalid="ignore", divide="ignore"):
            z = np.where(eff > 0, (df[col].to_numpy() - mean.to_numpy()) / eff, np.nan)
        pue_abs = (df[col].to_numpy() > p.pue_max) if kind == "high_pue" else np.zeros(len(df), bool)
        hit = (z >= p.z_threshold) | pue_abs
        if not hit.any():
            continue
        sel = np.flatnonzero(hit)
        sev = _severity(z, pue_abs, p)[sel]
        obs, mu, sd, zz = df[col].to_numpy()[sel], mean.to_numpy()[sel], eff[sel], z[sel]
        expl = [
            (f"{col} {o:.3f} exceeds the PUE limit {p.pue_max:.2f}" if (kind == "high_pue" and a and not (zv >= p.z_threshold))
             else f"{col} {o:.3f} is {zv:.1f} std devs above the same-hour baseline {m:.3f} (previous {p.window} days)")
            for o, m, zv, a in zip(obs, mu, zz, pue_abs[sel])]
        out.append(pd.DataFrame({
            "facility_id": df["facility_id"].to_numpy()[sel], "city": df["city"].to_numpy()[sel],
            "event_ts": df["ts"].dt.strftime("%Y-%m-%d %H:%M:%S").to_numpy()[sel], "anomaly_type": kind,
            "metric": col, "observed": obs, "baseline_mean": mu, "baseline_std": sd, "zscore": zz,
            "severity": sev, "explanation": expl}))
    out.append(detect_gaps(silver, p))
    res = pd.concat([o for o in out if len(o)], ignore_index=True) if any(len(o) for o in out) \
        else pd.DataFrame(columns=GOLD_ANOMALIES.column_names)
    return res[GOLD_ANOMALIES.column_names].sort_values(["facility_id", "event_ts", "anomaly_type"]).reset_index(drop=True)


def detect_gaps(silver: pd.DataFrame, params: AnomalyParams = DEFAULT_PARAMS) -> pd.DataFrame:
    """Missing hourly readings between consecutive valid timestamps of each facility."""
    s = silver[["facility_id", "city", "ts"]].sort_values(["facility_id", "ts"]).reset_index(drop=True)
    prev = s.groupby("facility_id")["ts"].shift(1)
    missing = ((s["ts"] - prev).dt.total_seconds() / 3600.0 - 1.0).round()
    sel = (missing >= 1).to_numpy()
    if not sel.any():
        return pd.DataFrame(columns=GOLD_ANOMALIES.column_names)
    n = missing.to_numpy()[sel]
    sev = np.where(n >= params.gap_critical_hours, "critical", np.where(n >= params.gap_high_hours, "high", "warning"))
    return pd.DataFrame({
        "facility_id": s["facility_id"].to_numpy()[sel], "city": s["city"].to_numpy()[sel],
        "event_ts": (prev + pd.Timedelta(hours=1)).dt.strftime("%Y-%m-%d %H:%M:%S").to_numpy()[sel],
        "anomaly_type": "missing_readings", "metric": "hourly_gap", "observed": n,
        "baseline_mean": np.nan, "baseline_std": np.nan, "zscore": np.nan, "severity": sev,
        "explanation": [f"{int(x)} consecutive hourly reading(s) missing" for x in n]})


# ------------------------------------------------------------------ evaluation vs ground truth
_GT_TO_DETECTED = {
    "energy_spike": {"energy_spike"},
    "cooling_fault": {"cooling_anomaly", "high_pue"},
    "water_anomaly": {"water_anomaly"},
    "missing_reading": {"missing_readings"},
}


def evaluate_recall(anomalies: pd.DataFrame, ground_truth: pd.DataFrame, warmup_days: int = 8,
                    data_start: str | None = None) -> pd.DataFrame:
    """Per injected-type recall: an event is detected if any matching anomaly falls inside it.

    Events during the first ``warmup_days`` have no baseline and are excluded.
    """
    gt = ground_truth.copy()
    gt["start"], gt["end"] = pd.to_datetime(gt["start_ts"]), pd.to_datetime(gt["end_ts"])
    start0 = pd.Timestamp(data_start) if data_start else gt["start"].min()
    an = anomalies.copy()
    an["t"] = pd.to_datetime(an["event_ts"])
    rows = []
    for gt_type, det_types in _GT_TO_DETECTED.items():
        ev = gt[(gt["anomaly_type"] == gt_type) & (gt["start"] >= start0 + pd.Timedelta(days=warmup_days))]
        a = an[an["anomaly_type"].isin(det_types)]
        hits = 0
        for r in ev.itertuples():
            m = a[(a["facility_id"] == r.facility_id) & (a["t"] >= r.start - pd.Timedelta(hours=1))
                  & (a["t"] <= r.end + pd.Timedelta(hours=1))]
            hits += int(len(m) > 0)
        rows.append({"injected_type": gt_type, "events": len(ev), "detected": hits,
                     "recall": hits / len(ev) if len(ev) else np.nan})
    return pd.DataFrame(rows)


def evaluate_hourly(anomalies: pd.DataFrame, ground_truth: pd.DataFrame, warmup_days: int = 8,
                    data_start: str | None = None) -> dict:
    """Hour-level precision/recall for the three signal anomaly types (gaps excluded).

    precision = flagged hours that fall inside an injected event / all flagged hours
    recall    = injected event hours (after warm-up) that were flagged / all injected event hours
    """
    kinds = {"energy_spike": {"energy_spike"}, "cooling_fault": {"cooling_anomaly", "high_pue"},
             "water_anomaly": {"water_anomaly"}}
    gt = ground_truth[ground_truth["anomaly_type"].isin(kinds)].copy()
    start0 = pd.Timestamp(data_start) if data_start else pd.to_datetime(ground_truth["start_ts"]).min()
    ev_hours = set()
    ev_by_type: dict = {k: set() for k in kinds}
    for r in gt.itertuples():
        for t in pd.date_range(r.start_ts, r.end_ts, freq="h"):
            key = (r.facility_id, t)
            ev_hours.add(key)
            if t >= start0 + pd.Timedelta(days=warmup_days):
                ev_by_type[r.anomaly_type].add(key)
    flagged = anomalies[anomalies["anomaly_type"].isin(set().union(*kinds.values()))].copy()
    flagged["t"] = pd.to_datetime(flagged["event_ts"])
    keys = set(zip(flagged["facility_id"], flagged["t"]))
    precision = len(keys & ev_hours) / len(keys) if keys else float("nan")
    per_type = {}
    for k, det in kinds.items():
        fk = set(zip(flagged.loc[flagged["anomaly_type"].isin(det), "facility_id"],
                     flagged.loc[flagged["anomaly_type"].isin(det), "t"]))
        per_type[k] = len(fk & ev_by_type[k]) / len(ev_by_type[k]) if ev_by_type[k] else float("nan")
    return {"flagged_hours": len(keys), "precision": precision, "recall_by_type": per_type}
