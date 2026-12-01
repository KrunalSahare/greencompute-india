import numpy as np
import pandas as pd
import pytest

from analytics import metrics as m


def test_pue_wue_cue_known_values():
    assert m.pue(150, 100) == pytest.approx(1.5)
    assert m.wue(180, 100) == pytest.approx(1.8)
    assert m.cue(71, 100) == pytest.approx(0.71)


def test_cooling_and_renewable_share_percentages():
    assert m.cooling_share_pct(30, 150) == pytest.approx(20.0)
    assert m.renewable_share_pct(45, 150) == pytest.approx(30.0)


def test_cost_and_emissions_unit_conversion():
    assert m.electricity_cost_inr(1000, 8.5) == pytest.approx(8500)
    assert m.emissions_kg(1000, 0.71) == pytest.approx(710)
    assert m.kg_to_tonnes(710) == pytest.approx(0.71)
    assert m.litres_to_kilolitres(2500) == pytest.approx(2.5)
    assert m.wh_to_kwh(1500) == pytest.approx(1.5)


@pytest.mark.parametrize("value,unit,expected", [
    (0.71, "kgCO2e/kWh", 0.71), (0.71, "tCO2e/MWh", 0.71), (710, "gCO2e/kWh", 0.71),
    (710, "kgCO2e/MWh", 0.71), (710, "tCO2e/GWh", 0.71)])
def test_emission_factor_unit_conversion(value, unit, expected):
    assert m.emission_factor_to_kg_per_kwh(value, unit) == pytest.approx(expected)


def test_unknown_emission_factor_unit_raises():
    with pytest.raises(ValueError, match="Unsupported"):
        m.emission_factor_to_kg_per_kwh(1, "furlongs")


def test_net_emissions_subtracts_renewables_and_floors_at_zero():
    assert m.net_emissions_kg(1000, 250, 0.7) == pytest.approx(525)
    assert m.net_emissions_kg(1000, 1200, 0.7) == pytest.approx(0)
    assert m.net_emissions_kg(1000, 1000, 0.7) == pytest.approx(0)


def test_zero_denominator_gives_nan_not_inf():
    assert np.isnan(m.pue(10, 0))
    assert np.isnan(m.wue(10, 0))
    assert np.isnan(m.cooling_share_pct(1, 0))


def test_negative_inputs_raise():
    for fn, args in ((m.pue, (-1, 1)), (m.pue, (1, -1)), (m.wue, (-5, 1)), (m.emissions_kg, (-1, 0.7)),
                     (m.electricity_cost_inr, (10, -1)), (m.renewable_share_pct, (-1, 10))):
        with pytest.raises(ValueError, match="non-negative"):
            fn(*args)


def test_nan_inputs_propagate():
    assert np.isnan(m.pue(float("nan"), 100))


def test_vectorised_inputs_keep_their_type_and_index():
    s = m.pue(pd.Series([150.0, 200.0], index=[5, 6]), pd.Series([100.0, 0.0], index=[5, 6]))
    assert isinstance(s, pd.Series) and list(s.index) == [5, 6]
    assert s.iloc[0] == pytest.approx(1.5) and np.isnan(s.iloc[1])
    arr = m.pue(np.array([150.0, 300.0]), np.array([100.0, 200.0]))
    assert isinstance(arr, np.ndarray) and arr.tolist() == [1.5, 1.5]


def test_ratio_of_sums_differs_from_mean_of_ratios():
    df = pd.DataFrame({"total_kwh": [100.0, 900.0], "it_kwh": [50.0, 450.0], "cooling_kwh": [20, 100.0],
                       "water_litres": [10.0, 270.0], "co2e_kg": [1.0, 5.0], "renewable_kwh": [0.0, 90.0]})
    out = m.derive_ratio_columns(df)
    assert out["pue"].tolist() == [2.0, 2.0]
    combined = m.derive_ratio_columns(df.sum().to_frame().T)
    assert out["wue"].tolist() == pytest.approx([0.2, 0.6])
    assert combined["wue"].iloc[0] == pytest.approx(280 / 500)           # ratio of sums = 0.56
    assert out["wue"].mean() == pytest.approx(0.4)                        # mean of ratios is different
    assert combined["wue"].iloc[0] != pytest.approx(out["wue"].mean())


def test_aggregate_metrics_bundle_is_consistent():
    r = m.aggregate_metrics(it_kwh=1000, cooling_kwh=300, total_kwh=1500, water_litres=1800, renewable_kwh=300,
                            co2e_kg=840, cost_inr=12000)
    assert r["pue"] == pytest.approx(1.5) and r["wue"] == pytest.approx(1.8) and r["cue"] == pytest.approx(0.84)
    assert r["cooling_share_pct"] == pytest.approx(20) and r["renewable_share_pct"] == pytest.approx(20)
