import numpy as np
import pandas as pd
import pytest

from common.schema import GOLD_DAILY_FACILITY, GOLD_MONTHLY_FACILITY
from pipeline import aggregation as ag
from tests.helpers import clean, reading, silver


def test_daily_ratios_are_ratio_of_sums_not_mean_of_ratios():
    res = clean([reading(hour=0, it_kwh=100, cooling_kwh=20, other_kwh=10, total_kwh=130, water_litres=100),
                 reading(hour=1, it_kwh=800, cooling_kwh=400, other_kwh=80, total_kwh=1280, water_litres=100)],
                capacity=2000)
    d = ag.daily_facility(res.silver).iloc[0]
    assert d["pue"] == pytest.approx((130 + 1280) / (100 + 800))
    assert d["pue"] != pytest.approx((1.3 + 1.6) / 2)
    assert d["wue"] == pytest.approx(200 / 900)
    assert d["hours"] == 2 and d["completeness_pct"] == pytest.approx(2 / 24 * 100)
    assert d["cooling_share_pct"] == pytest.approx(420 / 1410 * 100)


def test_daily_schema_and_hand_computed_sums():
    rows = [reading(hour=h) for h in range(24)]
    d = ag.daily_facility(clean(rows).silver)
    assert d.columns.tolist() == GOLD_DAILY_FACILITY.all_names
    r = d.iloc[0]
    assert r["hours"] == 24 and r["completeness_pct"] == 100
    assert r["it_kwh"] == 500 * 24 and r["total_kwh"] == 640 * 24
    assert r["cost_inr"] == pytest.approx(640 * 24 * 8)
    assert r["pue"] == pytest.approx(1.28) and r["wue"] == pytest.approx(1.2) and r["cue"] == pytest.approx((540 * 0.7) / 500)
    assert (r["year"], r["month"]) == (2023, 3)


def test_monthly_equals_sum_of_daily_on_generated_data():
    s = silver("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0).silver
    daily = ag.daily_facility(s)
    monthly = ag.monthly_facility(daily)
    assert monthly.columns.tolist() == GOLD_MONTHLY_FACILITY.all_names
    for col in ("it_kwh", "total_kwh", "water_litres", "co2e_kg", "cost_inr", "hours"):
        assert monthly[col].sum() == pytest.approx(daily[col].sum())
        assert monthly[col].sum() == pytest.approx(s[col].sum() if col != "hours" else len(s))
    assert (monthly["pue"] >= 1).all()
    row = monthly.iloc[0]
    assert row["pue"] == pytest.approx(row["total_kwh"] / row["it_kwh"])


def test_monthly_temperature_is_hours_weighted():
    rows = [reading(hour=h, temperature_c=20) for h in range(2)] + [
        dict(reading(hour=0), timestamp="2023-03-02 00:00:00", temperature_c="32")]
    m = ag.monthly_facility(ag.daily_facility(clean(rows).silver)).iloc[0]
    assert m["avg_temperature_c"] == pytest.approx((20 + 20 + 32) / 3)


def test_rollup_recomputes_ratios_across_facilities():
    s = silver("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0).silver
    daily = ag.daily_facility(s)
    city = ag.rollup(daily, ["city"])
    for _, r in city.iterrows():
        sub = s[s["city"] == r["city"]]
        assert r["pue"] == pytest.approx(sub["total_kwh"].sum() / sub["it_kwh"].sum())
        assert r["wue"] == pytest.approx(sub["water_litres"].sum() / sub["it_kwh"].sum())
        assert r["avg_temperature_c"] == pytest.approx(sub["temperature_c"].mean())
    overall = ag.rollup(daily, [])
    assert overall["total_kwh"].iloc[0] == pytest.approx(s["total_kwh"].sum())


def test_hourly_profile_and_weather_aggregates():
    s = silver("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0).silver
    prof = ag.hourly_profile(s)
    assert prof["day_of_week"].between(1, 7).all() and prof["hour_of_day"].between(0, 23).all()
    assert prof["samples"].sum() == len(s)
    w = pd.DataFrame({"city": "Mumbai", "timestamp": ["2023-01-01 00:00:00", "2023-01-01 12:00:00", "oops"],
                      "temperature_c": ["20", "30", "99"], "humidity_pct": ["50", "70", "1"], "data_source": "simulated"})
    dw = ag.daily_weather(w).iloc[0]
    assert (dw["avg_temperature_c"], dw["min_temperature_c"], dw["max_temperature_c"], dw["avg_humidity_pct"]) == (25, 20, 30, 60)
