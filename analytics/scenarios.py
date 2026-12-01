"""Sustainability scenario simulator: baseline vs proposed.

Model (period totals; all energy in kWh, water in litres, emissions in kgCO2e, money in INR)
  baseline   IT = it_kwh;  total = IT x PUE;  overhead = total - IT
             cooling = overhead x cooling_fraction_of_overhead;  other = overhead - cooling
  proposal   IT'      = IT x (1 + it_demand_change_pct/100)
             overhead' = IT' x (target_pue - 1)                  (target_pue defaults to baseline PUE)
             cooling'  = overhead' x cooling_fraction x (1 - cooling_efficiency_gain_pct/100)
             other'    = overhead' x (1 - cooling_fraction)
             total'    = IT' + cooling' + other'                 -> effective PUE'
             renewable' = total' x renewable_share_pct/100       (share defaults to baseline share)
             cost'      = total' x tariff;   CO2e' = (total' - renewable') x EF
             water'     = IT' x WUE' (WUE' = target_wue or baseline WUE) x (1 - water_reduction_pct/100)

CAVEAT - stacking: the cooling-efficiency gain is applied AFTER the overhead implied by target PUE. If you
set a lower target PUE AND a cooling gain you are modelling both effects; to model a PUE improvement that
comes purely from cooling, leave target_pue unset and use the cooling gain. Results are deterministic
arithmetic on your assumptions, not predictions of real-world savings.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass

from . import metrics


@dataclass(frozen=True)
class Baseline:
    it_kwh: float
    pue: float
    renewable_share_pct: float
    ef_kgco2e_per_kwh: float
    tariff_inr_per_kwh: float
    wue: float
    cooling_fraction_of_overhead: float = 0.8
    label: str = "Baseline"


@dataclass(frozen=True)
class Proposal:
    it_demand_change_pct: float = 0.0
    target_pue: float | None = None
    cooling_efficiency_gain_pct: float = 0.0
    renewable_share_pct: float | None = None
    target_wue: float | None = None
    water_reduction_pct: float = 0.0


@dataclass(frozen=True)
class ScenarioState:
    it_kwh: float
    cooling_kwh: float
    other_kwh: float
    total_kwh: float
    pue: float
    renewable_kwh: float
    renewable_share_pct: float
    cost_inr: float
    co2e_kg: float
    water_litres: float
    wue: float
    cue: float

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class ScenarioResult:
    baseline: ScenarioState
    proposed: ScenarioState
    delta: dict
    delta_pct: dict


def _check_range(name: str, value: float, lo: float, hi: float | None = None) -> None:
    if value is None or value != value or value < lo or (hi is not None and value > hi):
        raise ValueError(f"{name}={value!r} outside allowed range [{lo}, {hi if hi is not None else 'inf'}]")


def _state(it, pue, cooling_frac, renew_pct, ef, tariff, wue, cooling_gain_pct, water_red_pct) -> ScenarioState:
    overhead = it * (pue - 1.0)
    cooling = overhead * cooling_frac * (1.0 - cooling_gain_pct / 100.0)
    other = overhead * (1.0 - cooling_frac)
    total = it + cooling + other
    renewable = total * renew_pct / 100.0
    water = it * wue * (1.0 - water_red_pct / 100.0)
    co2e = float(metrics.net_emissions_kg(total, renewable, ef))
    return ScenarioState(
        it_kwh=it, cooling_kwh=cooling, other_kwh=other, total_kwh=total, pue=float(metrics.pue(total, it)),
        renewable_kwh=renewable, renewable_share_pct=float(metrics.renewable_share_pct(renewable, total)),
        cost_inr=float(metrics.electricity_cost_inr(total, tariff)), co2e_kg=co2e, water_litres=water,
        wue=float(metrics.wue(water, it)), cue=float(metrics.cue(co2e, it)))


def validate_baseline(b: Baseline) -> None:
    _check_range("it_kwh", b.it_kwh, 0)
    _check_range("pue", b.pue, 1.0)
    _check_range("renewable_share_pct", b.renewable_share_pct, 0, 100)
    _check_range("ef_kgco2e_per_kwh", b.ef_kgco2e_per_kwh, 0)
    _check_range("tariff_inr_per_kwh", b.tariff_inr_per_kwh, 0)
    _check_range("wue", b.wue, 0)
    _check_range("cooling_fraction_of_overhead", b.cooling_fraction_of_overhead, 0, 1)


def simulate(base: Baseline, prop: Proposal) -> ScenarioResult:
    validate_baseline(base)
    _check_range("it_demand_change_pct", prop.it_demand_change_pct, -100)
    _check_range("cooling_efficiency_gain_pct", prop.cooling_efficiency_gain_pct, 0, 100)
    _check_range("water_reduction_pct", prop.water_reduction_pct, 0, 100)
    if prop.target_pue is not None:
        _check_range("target_pue", prop.target_pue, 1.0)
    if prop.renewable_share_pct is not None:
        _check_range("renewable_share_pct", prop.renewable_share_pct, 0, 100)
    if prop.target_wue is not None:
        _check_range("target_wue", prop.target_wue, 0)

    b = _state(base.it_kwh, base.pue, base.cooling_fraction_of_overhead, base.renewable_share_pct,
               base.ef_kgco2e_per_kwh, base.tariff_inr_per_kwh, base.wue, 0.0, 0.0)
    it2 = base.it_kwh * (1 + prop.it_demand_change_pct / 100.0)
    p = _state(it2, prop.target_pue if prop.target_pue is not None else base.pue, base.cooling_fraction_of_overhead,
               prop.renewable_share_pct if prop.renewable_share_pct is not None else base.renewable_share_pct,
               base.ef_kgco2e_per_kwh, base.tariff_inr_per_kwh,
               prop.target_wue if prop.target_wue is not None else base.wue,
               prop.cooling_efficiency_gain_pct, prop.water_reduction_pct)
    bd, pd_ = b.as_dict(), p.as_dict()
    delta = {k: pd_[k] - bd[k] for k in bd}
    delta_pct = {k: (delta[k] / bd[k] * 100.0 if bd[k] else float("nan")) for k in bd}
    return ScenarioResult(b, p, delta, delta_pct)


def baseline_from_frame(df, annualise_days: float | None = None, label: str = "Baseline") -> Baseline:
    """Build a Baseline from a gold daily/monthly frame (any subset of facilities / dates).

    ``annualise_days`` scales the period totals to a year when the frame covers that many days.
    """
    s = df[["it_kwh", "cooling_kwh", "total_kwh", "water_litres", "renewable_kwh", "cost_inr", "co2e_gross_kg"]].sum()
    if s["it_kwh"] <= 0 or s["total_kwh"] <= 0:
        raise ValueError("selected data has no IT energy; cannot derive a baseline")
    scale = 365.0 / annualise_days if annualise_days else 1.0
    overhead = s["total_kwh"] - s["it_kwh"]
    return Baseline(
        it_kwh=float(s["it_kwh"] * scale), pue=float(s["total_kwh"] / s["it_kwh"]),
        renewable_share_pct=float(s["renewable_kwh"] / s["total_kwh"] * 100.0),
        ef_kgco2e_per_kwh=float(s["co2e_gross_kg"] / s["total_kwh"]),
        tariff_inr_per_kwh=float(s["cost_inr"] / s["total_kwh"]), wue=float(s["water_litres"] / s["it_kwh"]),
        cooling_fraction_of_overhead=float(min(max(s["cooling_kwh"] / overhead, 0.0), 1.0)) if overhead > 0 else 0.8,
        label=label)
