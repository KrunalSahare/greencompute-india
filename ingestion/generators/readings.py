"""Physically-motivated hourly readings for one facility.

Model (all coefficients are illustrative assumptions, see reference_data.py):
  IT load      = capacity_kw * utilisation(t); utilisation = base x diurnal x weekly x growth x AR(1) noise
  cooling      = IT * (base_ratio + temp_coeff*max(0, T-T_ref) + hum_coeff*max(0, RH-60)/40) * noise
  other infra  = IT * other_ratio * noise
  total        = IT + cooling + other
  water        = IT * L_per_IT_kWh(cooling type) * temperature factor * noise
  renewable    = min(total, ppa_share(year)*total + onsite_solar_kw*daylight*cloud)
  tariff       = base tariff(state, year) * time-of-day multiplier
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .noise import ar1_noise
from .reference_data import base_tariff, tod_multiplier


def simulate_clean_arrays(fac: dict, cooling: dict, idx: pd.DatetimeIndex, temp_city: np.ndarray,
                          hum_city: np.ndarray, ppa_by_year: dict, rng: np.random.Generator) -> dict:
    n = len(idx)
    hour = idx.hour.to_numpy()
    dow = idx.dayofweek.to_numpy()
    month = idx.month.to_numpy()
    year = idx.year.to_numpy()
    cap = fac["it_capacity_kw"]

    util = (fac["_base_util"] * (1 + 0.08 * np.sin(2 * np.pi * (hour - 14) / 24))
            * np.where(dow >= 5, 0.97, 1.0) * (1 + 0.04 * np.arange(n) / (24 * 365.0))
            * (1 + ar1_noise(rng, n, 0.9, 0.025)))
    it = cap * np.clip(util, 0.15, 0.97)

    temp = np.round(temp_city + fac["_temp_bias"] + rng.normal(0, 0.3, n), 2)
    hum = np.round(np.clip(hum_city + rng.normal(0, 1.5, n), 5.0, 100.0), 2)

    ratio = (cooling["base_cooling_ratio"]
             + cooling["temp_coeff_per_c"] * np.maximum(0.0, temp - cooling["ref_temp_c"])
             + cooling["humidity_coeff"] * np.maximum(0.0, hum - 60.0) / 40.0)
    cool = it * ratio * (1 + rng.normal(0, 0.02, n))
    other = it * fac["_other_ratio"] * (1 + rng.normal(0, 0.01, n))
    water = (it * cooling["water_l_per_it_kwh"] * np.maximum(0.5, 1 + 0.03 * (temp - 28.0))
             * (1 + rng.normal(0, 0.05, n)))
    return {"it": it, "cooling": cool, "other": other, "water": np.maximum(water, 0.0),
            "temp": temp, "hum": hum, "hour": hour, "month": month, "year": year}


def finish_readings(fac: dict, ts_str: np.ndarray, a: dict, ppa_by_year: dict, rng: np.random.Generator,
                    tariffs_by_year: dict) -> pd.DataFrame:
    """Compute total, renewable and tariff after any signal anomalies were applied."""
    n = len(ts_str)
    total = a["it"] + a["cooling"] + a["other"]
    hour, month, year = a["hour"], a["month"], a["year"]
    daylight = np.where((hour >= 6) & (hour <= 18), np.maximum(0.0, np.sin(np.pi * (hour - 6) / 12.0)), 0.0)
    cloud_base = np.where((month >= 6) & (month <= 9), 0.45, 0.9)
    cloud = np.clip(cloud_base + ar1_noise(rng, n, 0.95, 0.12), 0.05, 1.0)
    ppa = np.array([ppa_by_year[int(y)] for y in year]) if n else np.zeros(0)
    renewable = np.minimum(total, ppa * total + fac["_solar_kw"] * daylight * cloud)
    tariff = np.array([tariffs_by_year[int(y)] for y in year]) * tod_multiplier(hour)
    return pd.DataFrame({
        "facility_id": fac["facility_id"], "timestamp": ts_str, "city": fac["city"], "state": fac["state"],
        "it_kwh": np.round(a["it"], 4), "cooling_kwh": np.round(a["cooling"], 4),
        "other_kwh": np.round(a["other"], 4), "total_kwh": np.round(total, 4),
        "water_litres": np.round(a["water"], 2), "renewable_kwh": np.round(renewable, 4),
        "temperature_c": a["temp"], "humidity_pct": a["hum"], "cooling_type": fac["cooling_type"],
        "tariff_inr_per_kwh": np.round(tariff, 4), "data_source": "simulated",
    })


def tariff_lookup(state: str, years) -> dict:
    return {int(y): base_tariff(state, int(y)) for y in years}
