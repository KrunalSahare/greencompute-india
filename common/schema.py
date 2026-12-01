"""Canonical column contracts and table specifications.

Single source of truth for: raw file contracts, Silver/Gold table layouts, Hive DDL
generation, MySQL loader column checks and Spark output ordering.
"""
from __future__ import annotations

from dataclasses import dataclass

COOLING_TYPES = ["air_cooled_crac", "chilled_water", "evaporative", "free_cooling_hybrid", "liquid_cooling"]
WATER_SOURCES = ["municipal_supply", "treated_wastewater", "tanker", "borewell"]
DATA_SOURCE_CLASSES = ("measured", "publicly_reported", "estimated", "simulated")

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"  # pandas / strftime
SPARK_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"  # Spark pattern (same contract)

# ----------------------------------------------------------------- raw contracts
READING_COLUMNS = [
    "facility_id", "timestamp", "city", "state",
    "it_kwh", "cooling_kwh", "other_kwh", "total_kwh",
    "water_litres", "renewable_kwh", "temperature_c", "humidity_pct",
    "cooling_type", "tariff_inr_per_kwh", "data_source",
]
READING_NUMERIC_COLUMNS = [
    "it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres",
    "renewable_kwh", "temperature_c", "humidity_pct", "tariff_inr_per_kwh",
]
ENERGY_COLUMNS = ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh"]

WEATHER_COLUMNS = ["city", "timestamp", "temperature_c", "humidity_pct", "data_source"]
FACILITY_COLUMNS = [
    "facility_id", "facility_name", "city", "state", "latitude", "longitude", "tier",
    "it_capacity_kw", "cooling_type", "water_source", "commissioned_year", "data_source",
]
RENEWABLE_COLUMNS = ["facility_id", "year", "ppa_renewable_share", "onsite_solar_kw", "data_source"]
TARIFF_COLUMNS = ["state", "year", "tariff_inr_per_kwh", "data_source", "notes"]
EMISSION_FACTOR_COLUMNS = [
    "geography", "year", "ef_kgco2e_per_kwh", "unit", "source", "source_url", "data_class", "verified", "notes",
]
COOLING_SYSTEM_COLUMNS = [
    "cooling_type", "description", "base_cooling_ratio", "ref_temp_c", "temp_coeff_per_c",
    "humidity_coeff", "water_l_per_it_kwh", "data_source",
]

# dataset -> (file stem, required columns)
RAW_DATASETS = {
    "energy_readings": READING_COLUMNS,
    "weather_hourly": WEATHER_COLUMNS,
    "facilities": FACILITY_COLUMNS,
    "renewable_info": RENEWABLE_COLUMNS,
    "tariffs": TARIFF_COLUMNS,
    "emission_factors": EMISSION_FACTOR_COLUMNS,
    "cooling_systems": COOLING_SYSTEM_COLUMNS,
}

ANOMALY_TYPES = [
    "energy_spike", "cooling_fault", "water_anomaly", "sensor_fault", "unit_error",
    "inconsistent_total", "missing_reading", "duplicate_reading", "invalid_timestamp",
]


# ----------------------------------------------------------------- table specs
@dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple  # (name, hive_type, comment)
    partitions: tuple = ()  # (name, hive_type)
    comment: str = ""

    @property
    def column_names(self) -> list[str]:
        return [c[0] for c in self.columns]

    @property
    def partition_names(self) -> list[str]:
        return [p[0] for p in self.partitions]

    @property
    def all_names(self) -> list[str]:
        return self.column_names + self.partition_names


_METRIC_COLUMNS = (
    ("it_kwh", "double", "IT equipment energy, kWh"),
    ("cooling_kwh", "double", "Cooling energy, kWh"),
    ("other_kwh", "double", "Other infrastructure energy, kWh"),
    ("total_kwh", "double", "Total facility energy, kWh"),
    ("water_litres", "double", "Water consumption, litres"),
    ("renewable_kwh", "double", "Renewable electricity consumed, kWh"),
    ("cost_inr", "double", "Electricity expenditure, INR"),
    ("co2e_gross_kg", "double", "Location-based emissions: total_kwh x grid EF, kgCO2e"),
    ("co2e_kg", "double", "Emissions net of renewable electricity: (total_kwh - renewable_kwh) x grid EF, kgCO2e"),
    ("avg_temperature_c", "double", "Mean ambient temperature, C"),
    ("avg_humidity_pct", "double", "Mean relative humidity, %"),
    ("pue", "double", "total_kwh / it_kwh"),
    ("wue", "double", "water_litres / it_kwh, L/kWh"),
    ("cue", "double", "co2e_kg / it_kwh, kgCO2e/kWh"),
    ("cooling_share_pct", "double", "cooling_kwh / total_kwh x 100"),
    ("renewable_share_pct", "double", "renewable_kwh / total_kwh x 100"),
)
_DIM = (
    ("facility_id", "string", ""), ("city", "string", ""), ("state", "string", ""), ("cooling_type", "string", ""),
)

SILVER_READINGS = TableSpec(
    "silver_readings",
    (
        ("facility_id", "string", ""), ("ts", "timestamp", "Hour start, IST (naive)"),
        ("reading_date", "string", "YYYY-MM-DD"), ("hour", "int", "0-23"),
        ("city", "string", ""), ("state", "string", ""), ("cooling_type", "string", ""),
        ("it_kwh", "double", ""), ("cooling_kwh", "double", ""), ("other_kwh", "double", ""),
        ("total_kwh", "double", ""), ("water_litres", "double", ""), ("renewable_kwh", "double", ""),
        ("temperature_c", "double", ""), ("humidity_pct", "double", ""),
        ("tariff_inr_per_kwh", "double", ""), ("ef_kgco2e_per_kwh", "double", ""),
        ("cost_inr", "double", ""), ("co2e_gross_kg", "double", ""), ("co2e_kg", "double", ""),
        ("data_source", "string", ""), ("dq_flags", "string", "Comma separated data-quality flags"),
    ),
    (("year", "int"), ("month", "int")),
    "Validated, cleaned and enriched hourly readings",
)

GOLD_DAILY_FACILITY = TableSpec(
    "gold_daily_facility",
    _DIM + (("reading_date", "string", "YYYY-MM-DD"), ("hours", "int", "Valid hourly readings in the day"))
    + _METRIC_COLUMNS + (("completeness_pct", "double", "hours / 24 x 100"),),
    (("year", "int"), ("month", "int")),
    "Daily facility metrics (ratios recomputed from sums)",
)
GOLD_MONTHLY_FACILITY = TableSpec(
    "gold_monthly_facility",
    _DIM + (("days", "int", "Days with data"), ("hours", "int", "Valid hourly readings in the month"))
    + _METRIC_COLUMNS + (("completeness_pct", "double", "hours / (days_in_month x 24) x 100"),),
    (("year", "int"), ("month", "int")),
    "Monthly facility metrics (ratios recomputed from sums)",
)
GOLD_HOURLY_PROFILE = TableSpec(
    "gold_hourly_profile",
    (
        ("facility_id", "string", ""), ("city", "string", ""),
        ("day_of_week", "int", "ISO: 1=Monday ... 7=Sunday"), ("hour_of_day", "int", "0-23"),
        ("samples", "int", ""), ("avg_it_kwh", "double", ""), ("avg_cooling_kwh", "double", ""),
        ("avg_total_kwh", "double", ""), ("pue", "double", ""),
    ),
    (), "Average load profile by weekday and hour (heatmaps)",
)
GOLD_DAILY_WEATHER = TableSpec(
    "gold_daily_weather",
    (
        ("city", "string", ""), ("reading_date", "string", ""), ("avg_temperature_c", "double", ""),
        ("min_temperature_c", "double", ""), ("max_temperature_c", "double", ""), ("avg_humidity_pct", "double", ""),
    ),
    (), "Daily weather by city",
)
GOLD_ANOMALIES = TableSpec(
    "gold_anomalies",
    (
        ("facility_id", "string", ""), ("city", "string", ""), ("event_ts", "string", "YYYY-MM-DD HH:MM:SS"),
        ("anomaly_type", "string", "energy_spike|cooling_anomaly|water_anomaly|high_pue|missing_readings"),
        ("metric", "string", ""), ("observed", "double", ""), ("baseline_mean", "double", ""),
        ("baseline_std", "double", ""), ("zscore", "double", ""), ("severity", "string", "warning|high|critical"),
        ("explanation", "string", ""),
    ),
    (), "Explainable statistical anomalies (rolling same-hour baseline)",
)
DIM_FACILITIES = TableSpec(
    "dim_facilities",
    tuple((c, "string" if c not in ("latitude", "longitude", "it_capacity_kw") else "double", "")
          for c in FACILITY_COLUMNS if c not in ("tier", "commissioned_year"))
    + (("tier", "int", ""), ("commissioned_year", "int", "")),
    (), "Facility dimension (synthetic)",
)
DIM_EMISSION_FACTORS = TableSpec(
    "dim_emission_factors",
    (("geography", "string", ""), ("year", "int", ""), ("ef_kgco2e_per_kwh", "double", ""), ("unit", "string", ""),
     ("source", "string", ""), ("source_url", "string", ""), ("data_class", "string", ""),
     ("verified", "string", ""), ("notes", "string", "")),
    (), "Grid emission factors with provenance",
)
DIM_TARIFFS = TableSpec(
    "dim_tariffs",
    (("state", "string", ""), ("year", "int", ""), ("tariff_inr_per_kwh", "double", ""),
     ("data_source", "string", ""), ("notes", "string", "")),
    (), "Base electricity tariffs (illustrative assumptions)",
)

GOLD_TABLES = {t.name: t for t in (
    GOLD_DAILY_FACILITY, GOLD_MONTHLY_FACILITY, GOLD_HOURLY_PROFILE, GOLD_DAILY_WEATHER,
    GOLD_ANOMALIES, DIM_FACILITIES, DIM_EMISSION_FACTORS, DIM_TARIFFS)}
ALL_HIVE_TABLES = {SILVER_READINGS.name: SILVER_READINGS, **GOLD_TABLES}

HIVE_TO_PANDAS_NUMERIC = {"double", "int", "bigint"}
