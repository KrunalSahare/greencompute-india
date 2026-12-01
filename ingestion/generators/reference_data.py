"""Reference datasets and modelling parameters for the synthetic generator.

PROVENANCE WARNING
  Every number in this module is an ILLUSTRATIVE MODELLING ASSUMPTION. None of it is a
  measurement, none of it comes from a facility operator, and tariff / emission-factor
  values are NOT copied from any regulator publication. They are labelled
  ``estimated`` or ``simulated`` in every output file. Replace them with verified
  values (CEA, CERC / state commission tariff orders, IMD) before drawing conclusions.
"""
from __future__ import annotations

import pandas as pd

# city -> climatology parameters (simulated; loosely shaped like Indian city climates)
CITY_CLIMATE = {
    "Mumbai": dict(code="MUM", state="Maharashtra", lat=19.076, lon=72.877, mean_temp=27.6, annual_amp=2.6,
                   peak_month=5, diurnal_amp=3.2, hum_mean=70.0, monsoon_bump=15.0, winter_dip=10.0, monsoon_cooling=1.5),
    "Navi Mumbai": dict(code="NVM", state="Maharashtra", lat=19.033, lon=73.030, mean_temp=27.9, annual_amp=2.9,
                        peak_month=5, diurnal_amp=3.6, hum_mean=67.0, monsoon_bump=16.0, winter_dip=10.0, monsoon_cooling=1.6),
    "Pune": dict(code="PUN", state="Maharashtra", lat=18.520, lon=73.857, mean_temp=25.5, annual_amp=3.6,
                 peak_month=4, diurnal_amp=5.5, hum_mean=58.0, monsoon_bump=18.0, winter_dip=8.0, monsoon_cooling=2.5),
    "Chennai": dict(code="CHE", state="Tamil Nadu", lat=13.083, lon=80.270, mean_temp=29.0, annual_amp=3.0,
                    peak_month=5, diurnal_amp=3.5, hum_mean=72.0, monsoon_bump=6.0, winter_dip=0.0, monsoon_cooling=0.5),
    "Hyderabad": dict(code="HYD", state="Telangana", lat=17.385, lon=78.487, mean_temp=26.8, annual_amp=3.8,
                      peak_month=4, diurnal_amp=5.5, hum_mean=56.0, monsoon_bump=16.0, winter_dip=6.0, monsoon_cooling=2.0),
    "Bengaluru": dict(code="BLR", state="Karnataka", lat=12.972, lon=77.594, mean_temp=24.0, annual_amp=2.8,
                      peak_month=4, diurnal_amp=5.0, hum_mean=62.0, monsoon_bump=12.0, winter_dip=4.0, monsoon_cooling=1.5),
    "Noida": dict(code="NOI", state="Uttar Pradesh", lat=28.535, lon=77.391, mean_temp=25.5, annual_amp=9.0,
                  peak_month=6, diurnal_amp=6.5, hum_mean=55.0, monsoon_bump=20.0, winter_dip=-8.0, monsoon_cooling=3.0),
    "Kolkata": dict(code="KOL", state="West Bengal", lat=22.572, lon=88.364, mean_temp=27.0, annual_amp=4.5,
                    peak_month=5, diurnal_amp=4.0, hum_mean=72.0, monsoon_bump=12.0, winter_dip=4.0, monsoon_cooling=1.5),
}
ALL_CITIES = list(CITY_CLIMATE)
DEFAULT_CITIES = ("Mumbai", "Navi Mumbai")
CITY_WEIGHTS = {"Mumbai": 3, "Navi Mumbai": 2}  # others default to 1

COOLING_SYSTEMS = [
    dict(cooling_type="air_cooled_crac", description="Air-cooled CRAC/CRAH units with DX compressors",
         base_cooling_ratio=0.30, ref_temp_c=22.0, temp_coeff_per_c=0.012, humidity_coeff=0.06, water_l_per_it_kwh=0.05),
    dict(cooling_type="chilled_water", description="Water-cooled chillers with cooling towers",
         base_cooling_ratio=0.20, ref_temp_c=22.0, temp_coeff_per_c=0.008, humidity_coeff=0.04, water_l_per_it_kwh=1.60),
    dict(cooling_type="evaporative", description="Direct/indirect evaporative (adiabatic) cooling",
         base_cooling_ratio=0.15, ref_temp_c=22.0, temp_coeff_per_c=0.005, humidity_coeff=0.10, water_l_per_it_kwh=2.40),
    dict(cooling_type="free_cooling_hybrid", description="Economiser / free-cooling hybrid with trim chillers",
         base_cooling_ratio=0.12, ref_temp_c=18.0, temp_coeff_per_c=0.010, humidity_coeff=0.05, water_l_per_it_kwh=0.80),
    dict(cooling_type="liquid_cooling", description="Direct-to-chip / immersion liquid cooling",
         base_cooling_ratio=0.08, ref_temp_c=22.0, temp_coeff_per_c=0.003, humidity_coeff=0.00, water_l_per_it_kwh=0.30),
]
COOLING_TYPE_WEIGHTS = [0.25, 0.30, 0.15, 0.15, 0.15]
WATER_SOURCE_WEIGHTS = [0.50, 0.20, 0.20, 0.10]

# state -> illustrative base tariff, INR/kWh, in TARIFF_BASE_YEAR (NOT from any tariff order)
BASE_TARIFF_INR = {
    "Maharashtra": 8.5, "Tamil Nadu": 7.5, "Telangana": 7.8,
    "Karnataka": 7.2, "Uttar Pradesh": 7.9, "West Bengal": 8.0,
}
TARIFF_BASE_YEAR = 2020
TARIFF_ESCALATION = 0.025

# illustrative all-India grid emission factor (NOT copied from CEA); kgCO2e/kWh
EF_BASE_YEAR = 2020
EF_BASE_KG_PER_KWH = 0.72
EF_ANNUAL_DECLINE = 0.015
EF_REFERENCE_URL = "https://cea.nic.in/cdm-co2-baseline-database/"  # reference location; not fetched or verified


def tod_multiplier(hour):
    """Time-of-day tariff multiplier: off-peak 22-05h x0.90, evening peak 18-21h x1.15, else 1.0."""
    import numpy as np

    hour = np.asarray(hour)
    return np.where((hour >= 22) | (hour <= 5), 0.90, np.where((hour >= 18) & (hour <= 21), 1.15, 1.0))


def base_tariff(state: str, year: int) -> float:
    base = BASE_TARIFF_INR.get(state, 8.0)
    return round(base * (1 + TARIFF_ESCALATION) ** (year - TARIFF_BASE_YEAR), 4)


def emission_factor(year: int) -> float:
    return round(EF_BASE_KG_PER_KWH * (1 - EF_ANNUAL_DECLINE) ** (year - EF_BASE_YEAR), 5)


def build_cooling_systems() -> pd.DataFrame:
    df = pd.DataFrame(COOLING_SYSTEMS)
    df["data_source"] = "simulated"
    return df


def build_tariffs(years: list[int], states: list[str]) -> pd.DataFrame:
    rows = [
        dict(state=s, year=y, tariff_inr_per_kwh=base_tariff(s, y), data_source="estimated",
             notes="Illustrative assumption; replace with the applicable state electricity regulatory commission tariff order")
        for s in sorted(set(states)) for y in years
    ]
    return pd.DataFrame(rows)


def build_emission_factors(years: list[int]) -> pd.DataFrame:
    rows = [
        dict(geography="India", year=y, ef_kgco2e_per_kwh=emission_factor(y), unit="kgCO2e/kWh",
             source="ILLUSTRATIVE ASSUMPTION shaped like the all-India grid average (~0.7 kgCO2e/kWh); not copied from a publication",
             source_url=EF_REFERENCE_URL, data_class="estimated", verified="false",
             notes="Verify against the latest CEA CO2 Baseline Database before citing. Single all-India value; state-level factors not modelled.")
        for y in years
    ]
    return pd.DataFrame(rows)
