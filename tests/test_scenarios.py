import pytest

from analytics.scenarios import Baseline, Proposal, baseline_from_frame, simulate
from pipeline import aggregation as ag
from tests.helpers import silver

BASE = Baseline(it_kwh=1_000_000, pue=1.5, renewable_share_pct=20, ef_kgco2e_per_kwh=0.7,
                tariff_inr_per_kwh=8.0, wue=1.5, cooling_fraction_of_overhead=0.8)


def test_baseline_state_matches_hand_calculation():
    b = simulate(BASE, Proposal()).baseline
    assert b.total_kwh == pytest.approx(1_500_000) and b.cooling_kwh == pytest.approx(400_000)
    assert b.other_kwh == pytest.approx(100_000) and b.pue == pytest.approx(1.5)
    assert b.cost_inr == pytest.approx(12_000_000)
    assert b.co2e_kg == pytest.approx(1_500_000 * 0.8 * 0.7)
    assert b.water_litres == pytest.approx(1_500_000) and b.cue == pytest.approx(0.84)


def test_identity_scenario_has_zero_deltas():
    r = simulate(BASE, Proposal())
    assert all(v == pytest.approx(0) for v in r.delta.values())


def test_lower_pue_reduces_energy_cost_and_emissions_proportionally():
    r = simulate(BASE, Proposal(target_pue=1.3))
    assert r.proposed.total_kwh == pytest.approx(1_300_000)
    assert r.proposed.cost_inr == pytest.approx(10_400_000)
    assert r.delta["cost_inr"] == pytest.approx(-1_600_000)
    assert r.proposed.co2e_kg == pytest.approx(1_300_000 * 0.8 * 0.7)
    assert r.delta_pct["total_kwh"] == pytest.approx(-13.3333, rel=1e-3)
    assert r.proposed.water_litres == pytest.approx(r.baseline.water_litres)  # water unaffected by PUE alone


def test_cooling_efficiency_gain_only_reduces_cooling_energy():
    r = simulate(BASE, Proposal(cooling_efficiency_gain_pct=25))
    assert r.proposed.cooling_kwh == pytest.approx(300_000) and r.proposed.other_kwh == pytest.approx(100_000)
    assert r.proposed.total_kwh == pytest.approx(1_400_000) and r.proposed.pue == pytest.approx(1.4)


def test_it_demand_growth_scales_everything_linearly():
    r = simulate(BASE, Proposal(it_demand_change_pct=10))
    assert r.proposed.it_kwh == pytest.approx(1_100_000) and r.proposed.total_kwh == pytest.approx(1_650_000)
    assert r.proposed.water_litres == pytest.approx(1_650_000) and r.proposed.pue == pytest.approx(1.5)


def test_full_renewables_means_zero_net_emissions_but_unchanged_energy_and_cost():
    r = simulate(BASE, Proposal(renewable_share_pct=100))
    assert r.proposed.co2e_kg == pytest.approx(0) and r.proposed.cue == pytest.approx(0)
    assert r.proposed.total_kwh == pytest.approx(r.baseline.total_kwh)
    assert r.delta_pct["co2e_kg"] == pytest.approx(-100)


def test_water_levers():
    r = simulate(BASE, Proposal(water_reduction_pct=20))
    assert r.proposed.water_litres == pytest.approx(1_200_000) and r.proposed.wue == pytest.approx(1.2)
    r2 = simulate(BASE, Proposal(target_wue=0.5))
    assert r2.proposed.water_litres == pytest.approx(500_000)


def test_combined_scenario_is_consistent():
    r = simulate(BASE, Proposal(it_demand_change_pct=-10, target_pue=1.3, cooling_efficiency_gain_pct=10,
                                renewable_share_pct=50, water_reduction_pct=5))
    p = r.proposed
    it = 900_000
    overhead = it * 0.3
    total = it + overhead * 0.8 * 0.9 + overhead * 0.2
    assert p.total_kwh == pytest.approx(total)
    assert p.co2e_kg == pytest.approx(total * 0.5 * 0.7)
    assert p.cost_inr == pytest.approx(total * 8)
    assert p.water_litres == pytest.approx(900_000 * 1.5 * 0.95)


@pytest.mark.parametrize("prop", [Proposal(target_pue=0.9), Proposal(renewable_share_pct=120),
                                  Proposal(cooling_efficiency_gain_pct=-1), Proposal(it_demand_change_pct=-120),
                                  Proposal(water_reduction_pct=101), Proposal(target_wue=-1)])
def test_invalid_proposals_raise(prop):
    with pytest.raises(ValueError, match="outside allowed range"):
        simulate(BASE, prop)


def test_invalid_baseline_raises():
    with pytest.raises(ValueError):
        simulate(Baseline(1000, 0.8, 10, 0.7, 8, 1.0), Proposal())


def test_baseline_from_gold_frame_reproduces_observed_metrics():
    s = silver("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0).silver
    daily = ag.daily_facility(s)
    b = baseline_from_frame(daily)
    assert b.it_kwh == pytest.approx(s["it_kwh"].sum()) and b.pue == pytest.approx(s["total_kwh"].sum() / s["it_kwh"].sum())
    r = simulate(b, Proposal())
    assert r.baseline.total_kwh == pytest.approx(s["total_kwh"].sum())
    assert r.baseline.cost_inr == pytest.approx(s["cost_inr"].sum(), rel=1e-6)
    assert r.baseline.co2e_kg == pytest.approx(s["co2e_gross_kg"].sum() * (1 - s["renewable_kwh"].sum() / s["total_kwh"].sum()), rel=1e-6)
    annual = baseline_from_frame(daily, annualise_days=60)
    assert annual.it_kwh == pytest.approx(b.it_kwh * 365 / 60)
