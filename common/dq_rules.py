"""Data-quality rules shared by the pandas engine and the Spark jobs.

Keeping thresholds in one place guarantees both engines apply identical logic.
"""
from __future__ import annotations

from dataclasses import dataclass, field

MIN_TIMESTAMP = "2000-01-01 00:00:00"
MAX_TIMESTAMP = "2100-01-01 00:00:00"

# Capacity-relative physical limits for ONE HOUR of operation (kWh per hour = kW).
IT_MAX_X_CAPACITY = 1.25
COOLING_MAX_X_CAPACITY = 2.0
OTHER_MAX_X_CAPACITY = 0.5
TOTAL_MAX_X_CAPACITY = 3.0
WATER_MAX_L_PER_KW_CAPACITY = 50.0
UNIT_FACTOR = 1000.0  # Wh -> kWh

TEMPERATURE_RANGE_C = (-10.0, 55.0)
HUMIDITY_RANGE_PCT = (0.0, 100.0)

TOTAL_TOLERANCE_PCT = 0.01
TOTAL_TOLERANCE_ABS_KWH = 0.5

# Order matters: both engines concatenate flags in exactly this order.
FLAG_ORDER = [
    "unit_corrected",
    "invalid_it", "invalid_cooling", "invalid_other", "invalid_total",
    "invalid_water", "invalid_temperature", "invalid_humidity",
    "it_derived", "cooling_derived", "other_derived",
    "total_derived", "total_reconciled",
    "water_imputed", "weather_imputed",
    "renewable_assumed_zero", "renewable_clipped",
    "tariff_filled",
]

REJECT_REASONS = [
    "invalid_timestamp", "unknown_facility", "unrecoverable_energy",
]


@dataclass(frozen=True)
class DQRules:
    min_ts: str = MIN_TIMESTAMP
    max_ts: str = MAX_TIMESTAMP
    it_max_x_cap: float = IT_MAX_X_CAPACITY
    cooling_max_x_cap: float = COOLING_MAX_X_CAPACITY
    other_max_x_cap: float = OTHER_MAX_X_CAPACITY
    total_max_x_cap: float = TOTAL_MAX_X_CAPACITY
    water_max_per_kw: float = WATER_MAX_L_PER_KW_CAPACITY
    unit_factor: float = UNIT_FACTOR
    temperature_range: tuple = TEMPERATURE_RANGE_C
    humidity_range: tuple = HUMIDITY_RANGE_PCT
    total_tol_pct: float = TOTAL_TOLERANCE_PCT
    total_tol_abs: float = TOTAL_TOLERANCE_ABS_KWH
    flag_order: list = field(default_factory=lambda: list(FLAG_ORDER))


DEFAULT_RULES = DQRules()
