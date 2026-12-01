"""Anomaly-detection parameters shared by the pandas engine and the Spark job (no pandas import)."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AnomalyParams:
    window: int = 7              # previous same-hour observations used as the baseline
    min_periods: int = 5         # minimum non-null baseline observations
    z_threshold: float = 4.0
    z_high: float = 6.0
    z_critical: float = 10.0
    pue_max: float = 2.0
    # Relative floor on the baseline std (fraction of |baseline mean|). With only <=7 baseline
    # samples the sample std is noisy; a floor sized to each metric's natural variability stops
    # normal weather/load drift from scoring as an anomaly. Tuned on seed 42, validated on seed 11.
    floor_total: float = 0.05
    floor_cooling: float = 0.10
    floor_water: float = 0.20
    floor_pue: float = 0.05
    gap_high_hours: int = 4
    gap_critical_hours: int = 13

    def floor_for(self, metric: str) -> float:
        return {"total_kwh": self.floor_total, "cooling_ratio": self.floor_cooling,
                "water_per_it_kwh": self.floor_water, "pue": self.floor_pue}[metric]


DEFAULT_PARAMS = AnomalyParams()
# (anomaly_type, metric column) - order matters for parity with the Spark job
SERIES = [("energy_spike", "total_kwh"), ("cooling_anomaly", "cooling_ratio"),
          ("water_anomaly", "water_per_it_kwh"), ("high_pue", "pue")]
