import numpy as np
import pytest

from tests.helpers import clean, reading


def one(row_over=None, **kw):
    res = clean([reading(**(row_over or {}))], **kw)
    assert len(res.silver) == 1, f"expected 1 silver row, got {len(res.silver)}; rejects={res.stats['rejects']}"
    return res, res.silver.iloc[0]


def test_valid_row_passes_unchanged_with_derived_metrics():
    res, r = one()
    assert r["dq_flags"] == "" and res.stats["rows_rejected"] == 0
    assert r["total_kwh"] == 640 and r["it_kwh"] == 500
    assert r["cost_inr"] == pytest.approx(640 * 8)
    assert r["ef_kgco2e_per_kwh"] == pytest.approx(0.7)
    assert r["co2e_gross_kg"] == pytest.approx(640 * 0.7)
    assert r["co2e_kg"] == pytest.approx((640 - 100) * 0.7)
    assert (r["year"], r["month"], r["hour"], r["reading_date"]) == (2023, 3, 10, "2023-03-01")


@pytest.mark.parametrize("bad_ts", ["not-a-date", "2023-13-45 25:61:00", "", "31/12/2023 23:00", "1970-01-01 00:00:00",
                                    "2150-01-01 00:00:00"])
def test_invalid_or_implausible_timestamps_are_rejected(bad_ts):
    res = clean([reading(), reading(hour=11, timestamp=bad_ts)])
    assert len(res.silver) == 1
    assert res.stats["rejects"]["invalid_timestamp"] == 1
    assert res.rejects["reject_reason"].tolist() == ["invalid_timestamp"]
    assert res.rejects["timestamp"].tolist() == [bad_ts]  # raw value preserved for investigation


def test_exact_duplicates_are_removed_once():
    res = clean([reading(), reading(), reading(), reading(hour=11)])
    assert len(res.silver) == 2 and res.stats["duplicates_removed"] == 2


def test_unknown_facility_is_rejected():
    res = clean([reading(), reading(hour=11, facility_id="DC-XXX-999")])
    assert len(res.silver) == 1 and res.stats["rejects"]["unknown_facility"] == 1


def test_wh_instead_of_kwh_is_detected_and_corrected():
    _, r = one(dict(it_kwh=500_000, cooling_kwh=100_000, other_kwh=40_000, total_kwh=640_000))
    assert (r["it_kwh"], r["cooling_kwh"], r["other_kwh"], r["total_kwh"]) == (500, 100, 40, 640)
    assert r["dq_flags"] == "unit_corrected"


def test_negative_cooling_is_derived_from_total():
    _, r = one(dict(cooling_kwh=-5))
    assert r["cooling_kwh"] == pytest.approx(100)
    assert r["dq_flags"] == "invalid_cooling,cooling_derived"


def test_missing_it_is_derived_from_total_and_components():
    _, r = one(dict(it_kwh=""))
    assert r["it_kwh"] == pytest.approx(500) and r["dq_flags"] == "invalid_it,it_derived"


def test_missing_other_is_derived():
    _, r = one(dict(other_kwh="nan"))
    assert r["other_kwh"] == pytest.approx(40) and "other_derived" in r["dq_flags"]


def test_missing_total_is_recomputed_from_components():
    _, r = one(dict(total_kwh=""))
    assert r["total_kwh"] == pytest.approx(640) and r["dq_flags"] == "invalid_total,total_derived"


def test_inconsistent_total_is_reconciled_to_component_sum():
    _, r = one(dict(total_kwh=900))
    assert r["total_kwh"] == pytest.approx(640) and r["dq_flags"] == "total_reconciled"


def test_small_rounding_differences_in_total_are_tolerated():
    _, r = one(dict(total_kwh=640.3))
    assert r["total_kwh"] == pytest.approx(640.3) and r["dq_flags"] == ""


def test_two_missing_components_are_unrecoverable():
    res = clean([reading(), reading(hour=11, cooling_kwh="", other_kwh="")])
    assert len(res.silver) == 1 and res.stats["rejects"]["unrecoverable_energy"] == 1


def test_component_missing_with_missing_total_is_unrecoverable():
    res = clean([reading(), reading(hour=11, cooling_kwh="", total_kwh="")])
    assert len(res.silver) == 1 and res.stats["rejects"]["unrecoverable_energy"] == 1


def test_derived_value_that_would_be_negative_is_rejected():
    res = clean([reading(), reading(hour=11, cooling_kwh="", total_kwh=500)])  # 500 - 500 - 40 < 0
    assert len(res.silver) == 1 and res.stats["rejects"]["unrecoverable_energy"] == 1


def test_impossible_it_value_that_is_not_a_unit_error_is_treated_as_invalid():
    # 9e9 / 1000 is still far above capacity: not a unit slip, so IT is invalid and derived from the rest
    _, r = one(dict(it_kwh=9e9))
    assert r["it_kwh"] == pytest.approx(500) and "invalid_it" in r["dq_flags"]


def test_bad_temperature_and_humidity_are_imputed_from_weather():
    _, r = one(dict(temperature_c=-999, humidity_pct=250))
    assert r["temperature_c"] == pytest.approx(30.5) and r["humidity_pct"] == pytest.approx(65.5)
    assert r["dq_flags"] == "invalid_temperature,invalid_humidity,weather_imputed"


def test_missing_weather_leaves_value_missing_instead_of_inventing_one():
    res = clean([reading(hour=10), reading(timestamp="2023-06-01 00:00:00", temperature_c=-999)])
    row = res.silver[res.silver["reading_date"] == "2023-06-01"].iloc[0]
    assert np.isnan(row["temperature_c"]) and "weather_imputed" not in row["dq_flags"]


def test_invalid_water_is_imputed_from_facility_ratio():
    res = clean([reading(hour=10), reading(hour=11), reading(hour=12, water_litres=-3)])
    r = res.silver[res.silver["hour"] == 12].iloc[0]
    assert r["water_litres"] == pytest.approx(500 * 600 / 500)  # facility ratio 1.2 L/kWh x IT
    assert r["dq_flags"] == "invalid_water,water_imputed"


def test_water_without_any_valid_history_uses_cooling_system_default():
    _, r = one(dict(water_litres=""))
    assert r["water_litres"] == pytest.approx(500 * 1.6)


def test_renewable_above_total_is_clipped_and_negative_becomes_zero():
    res = clean([reading(hour=10, renewable_kwh=5000), reading(hour=11, renewable_kwh=-2), reading(hour=12, renewable_kwh="")])
    s = res.silver.set_index("hour")
    assert s.loc[10, "renewable_kwh"] == 640 and s.loc[10, "dq_flags"] == "renewable_clipped"
    assert s.loc[11, "renewable_kwh"] == 0 and s.loc[11, "dq_flags"] == "renewable_assumed_zero"
    assert s.loc[12, "renewable_kwh"] == 0 and s.loc[12, "dq_flags"] == "renewable_assumed_zero"
    assert s.loc[10, "co2e_kg"] == pytest.approx(0)  # fully renewable


def test_missing_tariff_is_filled_from_the_tariff_table():
    _, r = one(dict(tariff_inr_per_kwh=""))
    assert r["tariff_inr_per_kwh"] == pytest.approx(9.0) and r["dq_flags"] == "tariff_filled"
    assert r["cost_inr"] == pytest.approx(640 * 9.0)


def test_row_accounting_adds_up():
    rows = [reading(hour=h) for h in range(8)] + [reading(hour=3), reading(hour=20, timestamp="bad"),
                                                  reading(hour=21, facility_id="NOPE"),
                                                  reading(hour=22, cooling_kwh="", other_kwh="")]
    res = clean(rows)
    s = res.stats
    assert s["rows_in"] == len(rows)
    assert s["rows_out"] + s["rows_rejected"] + s["duplicates_removed"] == s["rows_in"]
    assert s["rows_out"] == 8 and s["duplicates_removed"] == 1 and s["rows_rejected"] == 3


def test_missing_required_columns_raise():
    import pandas as pd
    from pipeline.cleaning import clean_readings
    from tests.helpers import reference_frames
    with pytest.raises(ValueError, match="missing required columns"):
        clean_readings(pd.DataFrame({"facility_id": ["a"]}), *reference_frames())


def test_cleaning_recovers_injected_faults_exactly_on_generated_data():
    import pandas as pd
    from tests.helpers import dataset, silver
    d = dataset("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)
    gt = pd.read_csv(d / "anomaly_ground_truth.csv")
    n = gt["anomaly_type"].value_counts().to_dict()
    st = silver("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0).stats
    assert st["rejects"]["invalid_timestamp"] == n.get("invalid_timestamp", 0)
    assert st["duplicates_removed"] == n.get("duplicate_reading", 0)
    assert st["flags"].get("unit_corrected", 0) == n.get("unit_error", 0)
    assert st["flags"].get("total_reconciled", 0) == n.get("inconsistent_total", 0)
    invalid = sum(st["flags"].get(k, 0) for k in ("invalid_it", "invalid_cooling", "invalid_water",
                                                  "invalid_temperature", "invalid_humidity"))
    assert invalid == n.get("sensor_fault", 0)
