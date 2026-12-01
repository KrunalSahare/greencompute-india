"""Synthetic facility metadata. Names are explicitly fictional."""
from __future__ import annotations

import numpy as np
import pandas as pd

from common.schema import COOLING_TYPES, FACILITY_COLUMNS, WATER_SOURCES
from .reference_data import CITY_CLIMATE, CITY_WEIGHTS, COOLING_TYPE_WEIGHTS, WATER_SOURCE_WEIGHTS


def city_pattern(cities: list[str]) -> list[str]:
    pattern: list[str] = []
    for c in cities:
        pattern += [c] * CITY_WEIGHTS.get(c, 1)
    return pattern


def facility_rng(seed: int, i: int, stream: int) -> np.random.Generator:
    return np.random.default_rng(np.random.SeedSequence(seed, spawn_key=(1, i, stream)))


def build_facility(seed: int, i: int, cities: list[str]) -> dict:
    """Facility ``i`` depends only on (seed, i, cities), so datasets are prefix-stable."""
    pattern = city_pattern(cities)
    city = pattern[i % len(pattern)]
    p = CITY_CLIMATE[city]
    rng = facility_rng(seed, i, 0)
    seq = sum(1 for j in range(i + 1) if pattern[j % len(pattern)] == city)
    capacity = float(np.round(np.clip(rng.lognormal(7.4, 0.6), 500, 12000), 0))
    return {
        "facility_id": f"DC-{p['code']}-{seq:03d}",
        "facility_name": f"Synthetic Facility {p['code']}-{seq:03d}",
        "city": city,
        "state": p["state"],
        "latitude": round(p["lat"] + rng.normal(0, 0.05), 4),
        "longitude": round(p["lon"] + rng.normal(0, 0.05), 4),
        "tier": int(rng.choice([2, 3, 4], p=[0.3, 0.5, 0.2])),
        "it_capacity_kw": capacity,
        "cooling_type": str(rng.choice(COOLING_TYPES, p=COOLING_TYPE_WEIGHTS)),
        "water_source": str(rng.choice(WATER_SOURCES, p=WATER_SOURCE_WEIGHTS)),
        "commissioned_year": int(rng.integers(2008, 2023)),
        "data_source": "simulated",
        # not exported in facilities.csv; consumed by the readings simulator
        "_base_util": float(rng.uniform(0.45, 0.75)),
        "_other_ratio": float(rng.uniform(0.05, 0.09)),
        "_ppa_base": float(rng.uniform(0.0, 0.35)),
        "_solar_kw": float(np.round(capacity * rng.uniform(0.0, 0.08), 0)),
        "_temp_bias": float(rng.uniform(-0.5, 0.5)),
    }


def facilities_frame(facs: list[dict]) -> pd.DataFrame:
    return pd.DataFrame([{k: f[k] for k in FACILITY_COLUMNS} for f in facs], columns=FACILITY_COLUMNS)


def renewable_frame(facs: list[dict], years: list[int]) -> pd.DataFrame:
    rows = []
    y0 = years[0]
    for f in facs:
        for y in years:
            rows.append({"facility_id": f["facility_id"], "year": y,
                         "ppa_renewable_share": round(min(f["_ppa_base"] + 0.03 * (y - y0), 0.8), 4),
                         "onsite_solar_kw": f["_solar_kw"], "data_source": "simulated"})
    return pd.DataFrame(rows)
