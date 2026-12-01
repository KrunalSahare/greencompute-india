import functools
from datetime import date

import numpy as np
import pandas as pd
import pytest

from app.services import dashboard_data as dd
from common.schema import GOLD_TABLES
from pipeline.run_local import run_pipeline
from tests.helpers import ROOT, dataset

KW = dict(facilities=4, days=420, seed=17, anomalies=True, anomaly_scale=3.0)


@functools.lru_cache(maxsize=1)
def data():
    d = ROOT / "data_dash"
    run_pipeline(dataset("hive", **KW), "dash", d, "csv")
    return dd.load_data(d / "processed" / "gold")


def test_missing_data_raises_actionable_error(tmp_path):
    with pytest.raises(dd.DataNotFound, match="gcctl.py generate"):
        dd.load_data(tmp_path / "nothing")
    (tmp_path / "gold").mkdir()
    (tmp_path / "gold" / "_catalog.json").write_text("{}", encoding="utf-8")
    with pytest.raises(dd.DataNotFound, match="tables missing"):
        dd.load_data(tmp_path / "gold")


def test_loaded_tables_match_specs_and_have_date_columns():
    t = data().tables
    for name in dd.REQUIRED_TABLES:
        assert list(t[name].columns[:len(GOLD_TABLES[name].all_names)]) == GOLD_TABLES[name].all_names
    assert pd.api.types.is_datetime64_any_dtype(t["gold_daily_facility"]["date"])
    assert data().cooling_model["metrics"]["model"]["r2"] > 0.5 and "synthetic" in data().cooling_model["disclaimer"].lower()


def test_default_filters_cover_everything_and_filtering_works():
    t = data().tables
    f = dd.default_filters(t)
    daily = t["gold_daily_facility"]
    assert len(dd.filter_daily(daily, f)) == len(daily)
    one = dd.Filters(f.cities, (f.facilities[0],), date(2023, 3, 1), date(2023, 3, 31))
    sub = dd.filter_daily(daily, one)
    assert set(sub["facility_id"]) == {f.facilities[0]} and sub["date"].min() >= pd.Timestamp("2023-03-01") and sub["date"].max() <= pd.Timestamp("2023-03-31")
    assert dd.filter_daily(daily, dd.Filters(("Nowhere",), f.facilities, f.start, f.end)).empty


def test_facility_options_follow_selected_cities():
    t = data().tables
    mum = dd.facility_options(t, ["Mumbai"])
    assert mum and all("MUM" in x for x in mum)
    assert set(dd.facility_options(t, ["Mumbai", "Navi Mumbai"])) == set(t["dim_facilities"]["facility_id"])


def test_kpis_are_ratio_of_sums_and_empty_selection_is_safe():
    t = data().tables
    daily = t["gold_daily_facility"]
    k = dd.kpis(daily)
    assert k["pue"] == pytest.approx(daily["total_kwh"].sum() / daily["it_kwh"].sum())
    assert k["wue"] == pytest.approx(daily["water_litres"].sum() / daily["it_kwh"].sum())
    assert k["facilities"] == 4 and k["days"] == daily["date"].nunique()
    empty = dd.kpis(daily.iloc[0:0])
    assert np.isnan(empty["pue"]) and empty["facilities"] == 0


def test_monthly_trend_respects_the_date_range_exactly():
    t = data().tables
    f = dd.default_filters(t)
    part = dd.filter_daily(t["gold_daily_facility"], dd.Filters(f.cities, f.facilities, date(2023, 2, 10), date(2023, 3, 20)))
    m = dd.monthly(part)
    assert m["total_kwh"].sum() == pytest.approx(part["total_kwh"].sum())
    assert m["hours"].sum() == part["hours"].sum() and list(m["period"]) == sorted(m["period"])
    assert dd.monthly(part.iloc[0:0]).empty


def test_dimension_rollups_and_facility_summary():
    t = data().tables
    daily = t["gold_daily_facility"]
    c = dd.by_dimension(daily, "city")
    assert c["total_kwh"].is_monotonic_decreasing and c["total_kwh"].sum() == pytest.approx(daily["total_kwh"].sum())
    fs = dd.facility_summary(daily, t["dim_facilities"])
    assert len(fs) == 4 and {"it_capacity_kw", "water_source", "latitude"} <= set(fs.columns)


def test_heatmap_shapes_and_energy_weighted_pue():
    t = data().tables
    f = dd.default_filters(t)
    h = dd.load_heatmap(t["gold_hourly_profile"], f, "avg_total_kwh")
    assert h.shape == (7, 24) and list(h.index) == dd.WEEKDAYS and h.notna().all().all()
    p = dd.load_heatmap(t["gold_hourly_profile"], f, "pue")
    assert p.shape == (7, 24) and (p.stack() >= 1).all()
    assert dd.load_heatmap(t["gold_hourly_profile"], dd.Filters(("x",), (), f.start, f.end)).empty


def test_water_source_distribution_sums_to_100_percent():
    t = data().tables
    w = dd.water_by_source(t["gold_daily_facility"], t["dim_facilities"])
    assert w["share_pct"].sum() == pytest.approx(100) and w["water_litres"].sum() == pytest.approx(t["gold_daily_facility"]["water_litres"].sum())
    assert dd.water_by_source(t["gold_daily_facility"].iloc[0:0], t["dim_facilities"]).empty


def test_cooling_vs_temperature_shows_a_positive_slope_for_air_cooled():
    d = data().tables["gold_daily_facility"]
    g = dd.cooling_vs_temperature(d)
    for ctype, sub in g.groupby("cooling_type"):
        if ctype in ("air_cooled_crac", "chilled_water", "free_cooling_hybrid") and len(sub) > 6:
            assert np.polyfit(sub["temp_bin"], sub["cooling_per_it_kwh"], 1)[0] > 0
    corr = dd.daily_drivers_correlation(d)
    assert "all" in set(corr["cooling_type"])


def test_anomaly_filtering_summary_and_matrix():
    t = data().tables
    f = dd.default_filters(t)
    an = dd.filter_anomalies(t["gold_anomalies"], f)
    assert len(an) == len(t["gold_anomalies"])
    sub = dd.filter_anomalies(t["gold_anomalies"], f, types=["energy_spike"], severities=["high", "critical"])
    assert set(sub["anomaly_type"]) <= {"energy_spike"} and set(sub["severity"]) <= {"high", "critical"}
    s = dd.anomaly_summary(an)
    assert s["total"] == len(an) and sum(s["by_type"].values()) == len(an)
    mat = dd.anomaly_monthly_matrix(an)
    assert mat.values.sum() == len(an)
    assert dd.anomaly_summary(an.iloc[0:0])["total"] == 0 and dd.anomaly_monthly_matrix(an.iloc[0:0]).empty
    narrow = dd.filter_anomalies(t["gold_anomalies"], dd.Filters(f.cities, f.facilities, date(2023, 3, 1), date(2023, 3, 1)))
    assert pd.to_datetime(narrow["event_ts"]).dt.date.eq(date(2023, 3, 1)).all()


def test_scenario_baseline_from_selection_and_empty_scope():
    daily = data().tables["gold_daily_facility"]
    b = dd.scenario_baseline(daily)
    assert b.pue == pytest.approx(daily["total_kwh"].sum() / daily["it_kwh"].sum())
    assert b.it_kwh == pytest.approx(daily["it_kwh"].sum() * 365 / daily["date"].nunique())
    assert dd.scenario_baseline(daily.iloc[0:0]) is None


def test_provenance_and_verified_capacity_policy(tmp_path):
    prov = dd.provenance_table(data())
    assert (prov["classification"].isin(["simulated", "estimated"])).all()
    assert dd.verified_capacity(tmp_path) is None            # nothing is shown as verified unless a sourced file exists
    (tmp_path / "verified_capacity.csv").write_text("geography,installed_capacity_mw,source,source_url,as_of\nX,1,s,u,2024\n", encoding="utf-8")
    assert len(dd.verified_capacity(tmp_path)) == 1
    (tmp_path / "verified_capacity.csv").write_text("geography,mw\nX,1\n", encoding="utf-8")
    assert dd.verified_capacity(tmp_path) is None            # missing provenance columns -> rejected


def test_number_formatting():
    assert dd.fmt_energy(1_500_000) == "1.50 GWh" and dd.fmt_energy(2500) == "2.50 MWh" and dd.fmt_energy(12) == "12 kWh"
    assert dd.fmt_energy(float("nan")) == "n/a" and dd.fmt_num(1.2345, 2, "x") == "1.23x"
