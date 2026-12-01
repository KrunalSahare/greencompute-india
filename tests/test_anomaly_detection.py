import numpy as np
import pandas as pd
import pytest

from analytics.anomaly_detection import (AnomalyParams, detect_anomalies, detect_gaps, evaluate_hourly,
                                         evaluate_recall)
from tests.helpers import dataset, silver


def series(days=30, seed=0):
    rng = np.random.default_rng(seed)
    ts = pd.date_range("2023-01-01", periods=days * 24, freq="h")
    it = 800 * (1 + 0.02 * rng.standard_normal(len(ts)))
    cool = it * 0.3 * (1 + 0.02 * rng.standard_normal(len(ts)))
    other = it * 0.07
    return pd.DataFrame({"facility_id": "F1", "city": "Mumbai", "ts": ts, "hour": ts.hour, "it_kwh": it,
                         "cooling_kwh": cool, "other_kwh": other, "total_kwh": it + cool + other,
                         "water_litres": it * 1.5 * (1 + 0.03 * rng.standard_normal(len(ts)))})


def test_stable_series_has_no_anomalies():
    assert len(detect_anomalies(series())) == 0


def test_energy_spike_is_detected_with_severity_and_explanation():
    s = series()
    i = 24 * 20 + 5
    for c in ("it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres"):
        s.loc[i, c] *= 1.45
    a = detect_anomalies(s)
    hit = a[(a["anomaly_type"] == "energy_spike")]
    assert len(hit) == 1 and hit.iloc[0]["event_ts"] == str(s.loc[i, "ts"])
    assert hit.iloc[0]["severity"] in ("high", "critical") and hit.iloc[0]["zscore"] > 6
    assert "above the same-hour baseline" in hit.iloc[0]["explanation"]
    assert hit.iloc[0]["observed"] == pytest.approx(s.loc[i, "total_kwh"])


def test_cooling_fault_and_water_leak_are_flagged_on_the_right_metric():
    s = series()
    i = 24 * 15 + 3
    s.loc[i, "cooling_kwh"] *= 2.5
    s.loc[i, "total_kwh"] = s.loc[i, ["it_kwh", "cooling_kwh", "other_kwh"]].sum()
    s.loc[i + 1, "water_litres"] *= 5
    a = detect_anomalies(s)
    assert (a["anomaly_type"] == "cooling_anomaly").sum() == 1 and a.loc[a["anomaly_type"] == "cooling_anomaly", "event_ts"].iloc[0] == str(s.loc[i, "ts"])
    assert (a["anomaly_type"] == "water_anomaly").sum() == 1 and a.loc[a["anomaly_type"] == "water_anomaly", "event_ts"].iloc[0] == str(s.loc[i + 1, "ts"])


def test_absolute_pue_limit_triggers_high_pue():
    s = series()
    s["cooling_kwh"] = s["it_kwh"] * 1.1  # PUE ~ 2.2 for every hour, so no relative change vs. baseline
    s["total_kwh"] = s[["it_kwh", "cooling_kwh", "other_kwh"]].sum(axis=1)
    a = detect_anomalies(s)
    pue = a[a["anomaly_type"] == "high_pue"]
    assert len(pue) > 600 and (pue["severity"] == "high").all()
    assert "exceeds the PUE limit" in pue.iloc[0]["explanation"]


def test_no_baseline_during_warmup_means_no_early_detection():
    s = series()
    for c in ("it_kwh", "total_kwh"):
        s.loc[24 * 2 + 4, c] *= 1.6  # day 3: fewer than min_periods earlier observations at this hour
    assert (detect_anomalies(s)["anomaly_type"] == "energy_spike").sum() == 0


def test_missing_hours_are_reported_as_gaps_with_length_based_severity():
    s = series(10)
    s = s.drop(index=list(range(50, 55)) + list(range(100, 118))).reset_index(drop=True)
    g = detect_gaps(s).sort_values("event_ts")
    assert g["observed"].tolist() == [5, 18] and g["severity"].tolist() == ["high", "critical"]
    assert g.iloc[0]["event_ts"] == "2023-01-03 02:00:00"


def test_thresholds_are_configurable():
    s = series()
    s.loc[24 * 20 + 5, ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh"]] *= 1.2
    assert (detect_anomalies(s, AnomalyParams(z_threshold=3.0))["anomaly_type"] == "energy_spike").sum() == 1
    assert (detect_anomalies(s, AnomalyParams(z_threshold=50.0))["anomaly_type"] == "energy_spike").sum() == 0


# ---------------- measured quality on generated data (synthetic anomalies are strong; see docs) ----------------
def test_no_false_positives_on_clean_generated_data():
    s = silver("fp", facilities=6, days=150, seed=7, anomalies=False).silver
    a = detect_anomalies(s)
    a = a[a["anomaly_type"] != "missing_readings"]
    assert len(a) / len(s) * 1000 < 0.5  # < 0.5 false alarms per 1000 hours (measured: 0.0)


def test_recall_and_precision_against_injected_ground_truth():
    kw = dict(facilities=8, days=180, seed=11, anomalies=True, anomaly_scale=2.0)
    s = silver("gt", **kw).silver
    gt = pd.read_csv(dataset("gt", **kw) / "anomaly_ground_truth.csv")
    a = detect_anomalies(s)
    rec = evaluate_recall(a, gt).set_index("injected_type")
    for kind in ("energy_spike", "cooling_fault", "water_anomaly", "missing_reading"):
        assert rec.loc[kind, "events"] >= 5
        assert rec.loc[kind, "recall"] >= 0.9, (kind, rec.loc[kind].to_dict())
    h = evaluate_hourly(a, gt)
    assert h["precision"] >= 0.95, h
    assert all(v >= 0.85 for v in h["recall_by_type"].values()), h
