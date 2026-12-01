"""Shared test helpers: cached generated datasets and small hand-built raw frames."""
from __future__ import annotations

import functools
import tempfile
from pathlib import Path

import pandas as pd

from common.io import read_dataset
from ingestion.generators.generate import GenConfig, generate_dataset
from pipeline.bronze import dataset_files
from pipeline.cleaning import clean_readings

_TMP = tempfile.TemporaryDirectory(prefix="gc_tests_")
ROOT = Path(_TMP.name)


@functools.lru_cache(maxsize=None)
def dataset(name: str = "tiny", facilities: int = 3, days: int = 60, seed: int = 5, anomalies: bool = True,
            anomaly_scale: float = 3.0, fmt: str = "csv", start: str = "2023-01-01") -> Path:
    out = ROOT / f"{name}_{facilities}_{days}_{seed}_{int(anomalies)}_{anomaly_scale}_{fmt}_{start}"
    generate_dataset(GenConfig(facilities=facilities, days=days, seed=seed, anomalies=anomalies,
                               anomaly_scale=anomaly_scale, output_format=fmt, start_date=start), out)
    return out


def load_raw(d: Path) -> dict:
    out = {}
    for ds in ("energy_readings", "weather_hourly", "facilities", "tariffs", "emission_factors", "cooling_systems",
              "renewable_info"):
        frames = [read_dataset(f, raw=True) for f in dataset_files(d, ds)]
        out[ds] = pd.concat(frames, ignore_index=True)
    return out


@functools.lru_cache(maxsize=None)
def silver(name: str = "tiny", **kw):
    d = dataset(name, **kw)
    r = load_raw(d)
    return clean_readings(r["energy_readings"], r["facilities"], r["weather_hourly"], r["tariffs"],
                          r["emission_factors"], r["cooling_systems"])


# ---- hand-built single-facility frames for rule tests --------------------------------------
BASE = dict(facility_id="DC-T-001", timestamp="2023-03-01 10:00:00", city="Mumbai", state="Maharashtra",
            it_kwh="500", cooling_kwh="100", other_kwh="40", total_kwh="640", water_litres="600",
            renewable_kwh="100", temperature_c="28", humidity_pct="70", cooling_type="chilled_water",
            tariff_inr_per_kwh="8", data_source="simulated")


def reading(hour: int = 10, **over) -> dict:
    row = dict(BASE, timestamp=f"2023-03-01 {hour:02d}:00:00")
    row.update({k: str(v) for k, v in over.items()})
    return row


def reference_frames(capacity: float = 1000.0):
    fac = pd.DataFrame([dict(facility_id="DC-T-001", facility_name="Synthetic Facility T", city="Mumbai",
                             state="Maharashtra", latitude="19", longitude="72", tier="3",
                             it_capacity_kw=str(capacity), cooling_type="chilled_water", water_source="tanker",
                             commissioned_year="2015", data_source="simulated")])
    ts = pd.date_range("2023-03-01", periods=48, freq="h").strftime("%Y-%m-%d %H:%M:%S")
    weather = pd.DataFrame({"city": "Mumbai", "timestamp": ts, "temperature_c": "30.5", "humidity_pct": "65.5",
                            "data_source": "simulated"})
    tariffs = pd.DataFrame([dict(state="Maharashtra", year="2023", tariff_inr_per_kwh="9.0", data_source="estimated", notes="")])
    ef = pd.DataFrame([dict(geography="India", year="2023", ef_kgco2e_per_kwh="0.7", unit="kgCO2e/kWh", source="t",
                            source_url="", data_class="estimated", verified="false", notes="")])
    cool = pd.DataFrame([dict(cooling_type="chilled_water", description="", base_cooling_ratio="0.2", ref_temp_c="22",
                              temp_coeff_per_c="0.008", humidity_coeff="0.04", water_l_per_it_kwh="1.6",
                              data_source="simulated")])
    return fac, weather, tariffs, ef, cool


def clean(rows: list[dict], capacity: float = 1000.0):
    fac, weather, tariffs, ef, cool = reference_frames(capacity)
    return clean_readings(pd.DataFrame(rows), fac, weather, tariffs, ef, cool)
