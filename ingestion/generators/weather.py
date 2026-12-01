"""Simulated hourly weather per city: seasonal + diurnal + monsoon structure + autocorrelated noise."""
from __future__ import annotations

import numpy as np
import pandas as pd

from .noise import ar1_noise
from .reference_data import ALL_CITIES, CITY_CLIMATE


def _circular_distance(doy: np.ndarray, centre: float) -> np.ndarray:
    d = np.abs(doy - centre)
    return np.minimum(d, 365.0 - d)


def simulate_city_weather(city: str, index: pd.DatetimeIndex, seed: int) -> tuple[np.ndarray, np.ndarray]:
    p = CITY_CLIMATE[city]
    rng = np.random.default_rng(np.random.SeedSequence(seed, spawn_key=(2, ALL_CITIES.index(city))))
    n = len(index)
    doy = index.dayofyear.to_numpy().astype(float)
    hour = index.hour.to_numpy().astype(float)
    phase = 2 * np.pi * (doy / 365.25 - (p["peak_month"] - 0.5) / 12.0)
    monsoon = np.exp(-0.5 * (_circular_distance(doy, 200) / 35.0) ** 2)  # peaks mid-July
    winter = np.exp(-0.5 * (_circular_distance(doy, 15) / 40.0) ** 2)  # peaks mid-January
    temp = (p["mean_temp"] + p["annual_amp"] * np.cos(phase)
            + p["diurnal_amp"] * np.cos(2 * np.pi * (hour - 14) / 24)
            - p["monsoon_cooling"] * monsoon + ar1_noise(rng, n, 0.98, 1.2))
    hum = (p["hum_mean"] + p["monsoon_bump"] * monsoon - p["winter_dip"] * winter
           - 10.0 * np.cos(2 * np.pi * (hour - 14) / 24) + ar1_noise(rng, n, 0.97, 4.0))
    return np.round(temp, 2), np.round(np.clip(hum, 15.0, 100.0), 2)


def simulate_weather(cities: list[str], index: pd.DatetimeIndex, ts_str: np.ndarray, seed: int):
    """Returns (long DataFrame for the weather dataset, dict city -> (temp, humidity) arrays)."""
    arrays, frames = {}, []
    for city in cities:
        t, h = simulate_city_weather(city, index, seed)
        arrays[city] = (t, h)
        frames.append(pd.DataFrame({"city": city, "timestamp": ts_str, "temperature_c": t, "humidity_pct": h,
                                    "data_source": "simulated"}))
    return pd.concat(frames, ignore_index=True), arrays
