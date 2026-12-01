"""Sustainability metrics: PUE, WUE, CUE, cooling share, renewable share, cost, emissions.

UNITS AND BOUNDARIES (used consistently across the whole project)
  * Energy ............ kWh, measured over the same interval for every input
  * Water ............. litres (L)
  * Emission factor ... kgCO2e per kWh. (tCO2e/MWh is numerically identical.)
  * Emissions ......... kgCO2e   (use ``kg_to_tonnes`` for reporting)
  * Money ............. INR
  * Measurement boundary: facility meter. ``total_kwh`` = IT + cooling + other infrastructure.

All functions accept floats, numpy arrays or pandas Series and return the same kind.
Ratios return NaN (not inf) when the denominator is zero or negative. Negative inputs
raise ``ValueError``: negative energy, water or money are physically meaningless and
must be removed by the data-cleaning stage rather than silently flow into ratios.

Metric definitions
  PUE = total facility energy / IT energy
  WUE = water litres / IT energy kWh                     (L/kWh)
  CUE = CO2e kg / IT energy kWh                          (kgCO2e/kWh)
  cooling share   = cooling / total x 100
  renewable share = renewable / total x 100
  cost            = energy kWh x tariff INR/kWh
  emissions (net) = (total kWh - renewable kWh) x EF     (renewable assumed zero-emission;
                                                          life-cycle emissions are ignored)
  emissions (gross / location-based) = total kWh x EF
"""
from __future__ import annotations

import numpy as np
import pandas as pd

KG_PER_TONNE = 1000.0
LITRES_PER_KILOLITRE = 1000.0
WH_PER_KWH = 1000.0
KWH_PER_MWH = 1000.0

_EF_TO_KG_PER_KWH = {
    "kgco2e/kwh": 1.0,
    "tco2e/mwh": 1.0,  # 1000 kg / 1000 kWh
    "gco2e/kwh": 1e-3,
    "tco2e/gwh": 1e-3,  # 1000 kg / 1,000,000 kWh
    "kgco2e/mwh": 1e-3,
    "lbco2e/mwh": 0.45359237e-3,
}


def _as_array(x) -> np.ndarray:
    return np.asarray(x, dtype=float)


def _dispatch(result: np.ndarray, *inputs):
    for item in inputs:
        if isinstance(item, pd.Series):
            return pd.Series(result, index=item.index)
    if result.ndim == 0:
        return float(result)
    return result


def _require_non_negative(name: str, x) -> np.ndarray:
    arr = _as_array(x)
    if np.any(arr[~np.isnan(arr)] < 0):
        raise ValueError(f"{name} must be non-negative")
    return arr


def _safe_div(num: np.ndarray, den: np.ndarray) -> np.ndarray:
    num, den = np.broadcast_arrays(_as_array(num), _as_array(den))
    out = np.full(num.shape, np.nan, dtype=float)
    np.divide(num, den, out=out, where=den > 0)
    return out


# ------------------------------------------------------------------- unit helpers
def kg_to_tonnes(kg):
    return _dispatch(_as_array(kg) / KG_PER_TONNE, kg)


def litres_to_kilolitres(litres):
    return _dispatch(_as_array(litres) / LITRES_PER_KILOLITRE, litres)


def wh_to_kwh(wh):
    return _dispatch(_as_array(wh) / WH_PER_KWH, wh)


def emission_factor_to_kg_per_kwh(value, unit: str):
    """Convert an emission factor in ``unit`` to kgCO2e/kWh."""
    key = unit.replace(" ", "").lower()
    if key not in _EF_TO_KG_PER_KWH:
        raise ValueError(f"Unsupported emission factor unit {unit!r}; supported: {sorted(_EF_TO_KG_PER_KWH)}")
    return _dispatch(_as_array(value) * _EF_TO_KG_PER_KWH[key], value)


# ------------------------------------------------------------------- core metrics
def pue(total_kwh, it_kwh):
    """Power Usage Effectiveness = total facility energy / IT energy (dimensionless, >= 1)."""
    t, i = _require_non_negative("total_kwh", total_kwh), _require_non_negative("it_kwh", it_kwh)
    return _dispatch(_safe_div(t, i), total_kwh, it_kwh)


def wue(water_litres, it_kwh):
    """Water Usage Effectiveness = litres / IT kWh (L/kWh)."""
    w, i = _require_non_negative("water_litres", water_litres), _require_non_negative("it_kwh", it_kwh)
    return _dispatch(_safe_div(w, i), water_litres, it_kwh)


def cue(co2e_kg, it_kwh):
    """Carbon Usage Effectiveness = kgCO2e / IT kWh (kgCO2e/kWh)."""
    c, i = _require_non_negative("co2e_kg", co2e_kg), _require_non_negative("it_kwh", it_kwh)
    return _dispatch(_safe_div(c, i), co2e_kg, it_kwh)


def cooling_share_pct(cooling_kwh, total_kwh):
    c, t = _require_non_negative("cooling_kwh", cooling_kwh), _require_non_negative("total_kwh", total_kwh)
    return _dispatch(_safe_div(c, t) * 100.0, cooling_kwh, total_kwh)


def renewable_share_pct(renewable_kwh, total_kwh):
    r, t = _require_non_negative("renewable_kwh", renewable_kwh), _require_non_negative("total_kwh", total_kwh)
    return _dispatch(_safe_div(r, t) * 100.0, renewable_kwh, total_kwh)


def electricity_cost_inr(energy_kwh, tariff_inr_per_kwh):
    e, t = _require_non_negative("energy_kwh", energy_kwh), _require_non_negative("tariff", tariff_inr_per_kwh)
    return _dispatch(e * t, energy_kwh, tariff_inr_per_kwh)


def emissions_kg(energy_kwh, ef_kgco2e_per_kwh):
    """CO2e in kg for ``energy_kwh`` at an emission factor in kgCO2e/kWh."""
    e, f = _require_non_negative("energy_kwh", energy_kwh), _require_non_negative("ef", ef_kgco2e_per_kwh)
    return _dispatch(e * f, energy_kwh, ef_kgco2e_per_kwh)


def net_emissions_kg(total_kwh, renewable_kwh, ef_kgco2e_per_kwh):
    """Emissions after netting renewable electricity: (total - renewable) x EF, floored at zero."""
    t = _require_non_negative("total_kwh", total_kwh)
    r = _require_non_negative("renewable_kwh", renewable_kwh)
    f = _require_non_negative("ef", ef_kgco2e_per_kwh)
    return _dispatch(np.maximum(t - r, 0.0) * f, total_kwh, renewable_kwh, ef_kgco2e_per_kwh)


def derive_ratio_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add pue/wue/cue/cooling_share_pct/renewable_share_pct computed from SUM columns.

    Ratios must always be recomputed from summed numerators and denominators; averaging
    pre-computed ratios over unequal weights gives wrong answers.
    """
    out = df.copy()
    out["pue"] = pue(out["total_kwh"], out["it_kwh"])
    out["wue"] = wue(out["water_litres"], out["it_kwh"])
    out["cue"] = cue(out["co2e_kg"], out["it_kwh"])
    out["cooling_share_pct"] = cooling_share_pct(out["cooling_kwh"], out["total_kwh"])
    out["renewable_share_pct"] = renewable_share_pct(out["renewable_kwh"], out["total_kwh"])
    return out


def aggregate_metrics(it_kwh: float, cooling_kwh: float, total_kwh: float, water_litres: float,
                      renewable_kwh: float, co2e_kg: float, cost_inr: float) -> dict:
    """All headline metrics for a set of already-summed quantities."""
    return {
        "it_kwh": it_kwh, "cooling_kwh": cooling_kwh, "total_kwh": total_kwh,
        "water_litres": water_litres, "renewable_kwh": renewable_kwh,
        "co2e_kg": co2e_kg, "cost_inr": cost_inr,
        "pue": pue(total_kwh, it_kwh), "wue": wue(water_litres, it_kwh), "cue": cue(co2e_kg, it_kwh),
        "cooling_share_pct": cooling_share_pct(cooling_kwh, total_kwh),
        "renewable_share_pct": renewable_share_pct(renewable_kwh, total_kwh),
    }
