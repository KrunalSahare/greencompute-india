"""Configurable, reproducible synthetic data generator.

Examples
  python -m ingestion.generators.generate --facilities 10 --years 2 --start-date 2023-01-01 --seed 42
  python -m ingestion.generators.generate --facilities 20 --years 5 --output-format parquet   # 876,000 rows
  python -m ingestion.generators.generate --facilities 500 --years 5 --output-format parquet  # 21,900,000 rows

``--years N`` produces N x 365 days (so reference volumes match exactly; with leap days the
final calendar year ends a day early). ``--days`` overrides it for small test datasets.
Facility i depends only on (seed, i): a 500-facility dataset begins with the same 20
facilities as a 20-facility dataset.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from common.config import DEFAULT_RUN_NAME, SYNTHETIC_DIR
from common.io import resolve_format, write_file
from common.logging_setup import configure_logging, get_logger
from common.schema import READING_COLUMNS
from .anomalies import AnomalyConfig, apply_row_anomalies, apply_signal_anomalies
from .facilities import build_facility, facility_rng, facilities_frame, renewable_frame
from .provenance import write_manifest
from .readings import finish_readings, simulate_clean_arrays, tariff_lookup
from .reference_data import (ALL_CITIES, CITY_CLIMATE, DEFAULT_CITIES, build_cooling_systems,
                             build_emission_factors, build_tariffs)
from .weather import simulate_weather
from .writers import ChunkedWriter, file_name

log = get_logger("generator")


@dataclass
class GenConfig:
    facilities: int = 10
    years: int = 2
    days: int | None = None
    start_date: str = "2023-01-01"
    seed: int = 42
    output_format: str = "csv"
    cities: tuple = DEFAULT_CITIES
    anomaly_scale: float = 1.0
    anomalies: bool = True

    @property
    def n_days(self) -> int:
        return self.days if self.days else self.years * 365


def expected_rows(facilities: int, years: int) -> int:
    """Nominal hourly records before missing/duplicate injection (reference volumes in the brief)."""
    return facilities * 24 * 365 * years


def clear_previous_outputs(out_dir: Path) -> None:
    """Remove files a previous generation wrote here, so stale year files / other-format copies can never be mixed in."""
    import shutil

    shutil.rmtree(out_dir / "energy_readings", ignore_errors=True)
    for pattern in ("weather_hourly.*", "facilities.*", "renewable_info.*", "tariffs.*", "emission_factors.*",
                    "cooling_systems.*", "anomaly_ground_truth.*", "data_provenance.json"):
        for f in out_dir.glob(pattern):
            f.unlink()


def generate_dataset(cfg: GenConfig, out_dir: Path) -> dict:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    clear_previous_outputs(out_dir)
    fmt = resolve_format(cfg.output_format)
    cities = list(cfg.cities)
    unknown = [c for c in cities if c not in CITY_CLIMATE]
    if unknown:
        raise ValueError(f"Unknown cities {unknown}; available: {ALL_CITIES}")
    if cfg.facilities < 1 or cfg.n_days < 1:
        raise ValueError("facilities and years/days must be >= 1")
    t0 = time.time()

    n_hours = cfg.n_days * 24
    idx = pd.date_range(cfg.start_date, periods=n_hours, freq="h")
    ts_str = idx.strftime("%Y-%m-%d %H:%M:%S").to_numpy()
    years = sorted(set(int(y) for y in idx.year))
    year_arr = idx.year.to_numpy()

    facs = [build_facility(cfg.seed, i, cities) for i in range(cfg.facilities)]
    states = sorted({f["state"] for f in facs})
    cooling_df = build_cooling_systems()
    cooling = {r["cooling_type"]: r for r in cooling_df.to_dict("records")}
    ref_years = list(range(years[0] - 1, years[-1] + 2))

    weather_df, weather_arrays = simulate_weather(cities, idx, ts_str, cfg.seed)
    anomaly_cfg = AnomalyConfig(enabled=cfg.anomalies, scale=cfg.anomaly_scale)
    ren_df = renewable_frame(facs, years)
    ppa_lookup = {(r.facility_id, int(r.year)): float(r.ppa_renewable_share) for r in ren_df.itertuples()}

    writers = {y: ChunkedWriter(out_dir / "energy_readings" / file_name("energy_readings", fmt, f"_{y}"), fmt)
               for y in years}
    ground_truth: list[dict] = []
    for i, fac in enumerate(facs):
        rng = facility_rng(cfg.seed, i, 1)
        rng_anom = facility_rng(cfg.seed, i, 2)
        temp_c, hum_c = weather_arrays[fac["city"]]
        ppa = {y: ppa_lookup[(fac["facility_id"], y)] for y in years}
        arrays = simulate_clean_arrays(fac, cooling[fac["cooling_type"]], idx, temp_c, hum_c, ppa, rng)
        ground_truth += apply_signal_anomalies(rng_anom, anomaly_cfg, fac["facility_id"], fac["it_capacity_kw"], ts_str, arrays)
        df = finish_readings(fac, ts_str, arrays, ppa, rng, tariff_lookup(fac["state"], years))
        df, gt_rows = apply_row_anomalies(rng_anom, anomaly_cfg, fac["facility_id"], ts_str, df)
        ground_truth += gt_rows
        # route each row to the file of its (original) calendar year
        row_year = pd.to_numeric(df["timestamp"].str.slice(0, 4), errors="coerce")
        fallback = row_year.isna() | ~row_year.isin(years)
        if fallback.any():  # unparseable timestamps: keep them in the first-year file
            row_year = row_year.where(~fallback, years[0])
        for y, part in df.groupby(row_year.astype(int)):
            writers[int(y)].write(part[READING_COLUMNS])
        if (i + 1) % 25 == 0 or i + 1 == len(facs):
            log.info("generated %d/%d facilities (%.1fs)", i + 1, len(facs), time.time() - t0)
    for w in writers.values():
        w.close()

    datasets: dict = {"energy_readings": {"files": [w.path for w in writers.values()],
                                          "rows": sum(w.rows for w in writers.values())}}
    small = {
        "facilities": facilities_frame(facs), "renewable_info": ren_df,
        "tariffs": build_tariffs(ref_years, states), "emission_factors": build_emission_factors(ref_years),
        "cooling_systems": cooling_df,
    }
    for name, frame in small.items():
        path = write_file(frame, out_dir / f"{name}.csv", "csv")
        datasets[name] = {"files": [path], "rows": len(frame)}
    wpath = write_file(weather_df, out_dir / file_name("weather_hourly", fmt), fmt)
    datasets["weather_hourly"] = {"files": [wpath], "rows": len(weather_df)}
    gt_cols = ["facility_id", "start_ts", "end_ts", "anomaly_type", "magnitude", "hours"]
    gt_df = pd.DataFrame(ground_truth, columns=gt_cols).sort_values(["facility_id", "start_ts"]).reset_index(drop=True)
    gpath = write_file(gt_df, out_dir / "anomaly_ground_truth.csv", "csv")
    datasets["anomaly_ground_truth"] = {"files": [gpath], "rows": len(gt_df)}

    config = {**asdict(cfg), "cities": cities, "resolved_format": fmt, "n_days": cfg.n_days,
              "nominal_rows": expected_rows(cfg.facilities, 1) * cfg.n_days // 365 if not cfg.days
              else cfg.facilities * 24 * cfg.n_days,
              "date_range": [str(idx[0]), str(idx[-1])], "numpy_version": np.__version__,
              "pandas_version": pd.__version__}
    manifest = write_manifest(out_dir, config, datasets)
    manifest["elapsed_seconds"] = round(time.time() - t0, 2)
    log.info("wrote %s readings rows to %s in %.1fs", f"{datasets['energy_readings']['rows']:,}", out_dir,
             manifest["elapsed_seconds"])
    return manifest


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="GreenCompute India synthetic data generator")
    p.add_argument("--facilities", type=int, default=10, help="number of facilities (default 10)")
    p.add_argument("--years", type=int, default=2, help="N x 365 days (default 2)")
    p.add_argument("--days", type=int, default=None, help="override --years with an exact number of days")
    p.add_argument("--start-date", default="2023-01-01")
    p.add_argument("--output-format", choices=["csv", "json", "parquet", "auto"], default="csv")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--cities", default=",".join(DEFAULT_CITIES), help=f"comma list from: {', '.join(ALL_CITIES)}")
    p.add_argument("--anomaly-scale", type=float, default=1.0, help="multiplier for all anomaly rates")
    p.add_argument("--no-anomalies", action="store_true")
    p.add_argument("--name", default=DEFAULT_RUN_NAME, help="run name; output goes to data/synthetic/<name>")
    p.add_argument("--output-dir", default=None, help="explicit output directory (overrides --name)")
    return p


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    a = build_parser().parse_args(argv)
    cfg = GenConfig(facilities=a.facilities, years=a.years, days=a.days, start_date=a.start_date, seed=a.seed,
                    output_format=a.output_format, cities=tuple(c.strip() for c in a.cities.split(",") if c.strip()),
                    anomaly_scale=a.anomaly_scale, anomalies=not a.no_anomalies)
    out = Path(a.output_dir) if a.output_dir else SYNTHETIC_DIR / a.name
    if cfg.facilities * cfg.n_days * 24 > 5_000_000:
        log.warning("Large dataset (%s nominal rows). Use --output-format parquet and expect minutes of runtime.",
                    f"{cfg.facilities * cfg.n_days * 24:,}")
    manifest = generate_dataset(cfg, out)
    print(json.dumps({"output_dir": str(out), "readings_rows": manifest["datasets"]["energy_readings"]["rows"],
                      "elapsed_seconds": manifest["elapsed_seconds"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
