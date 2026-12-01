"""Local (pandas) end-to-end pipeline: raw -> Bronze landing -> Silver -> Gold -> anomalies -> quality checks.

This is the dependency-light engine: it needs only numpy/pandas (+ pyarrow for Parquet). It
produces exactly the same Gold schema as the Spark engine, so the dashboard works with either.

    python -m pipeline.run_local --input data/synthetic/dev --run dev
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from analytics.anomaly_detection import detect_anomalies
from common import config
from common.io import resolve_format, write_dataset
from common.logging_setup import configure_logging, get_logger
from common.schema import DIM_EMISSION_FACTORS, DIM_FACILITIES, DIM_TARIFFS, GOLD_TABLES
from . import aggregation as agg
from .bronze import assert_valid_raw, land_bronze, load_raw
from .cleaning import clean_readings
from .quality import assert_quality, completeness_report, run_quality_checks

log = get_logger("pipeline")


def _typed(df: pd.DataFrame, spec) -> pd.DataFrame:
    out = df.copy()
    for name, htype, _ in spec.columns:
        if name in out.columns and htype in ("double", "int", "bigint"):
            out[name] = pd.to_numeric(out[name], errors="coerce")
            if htype != "double":
                out[name] = out[name].astype("Int64") if out[name].isna().any() else out[name].astype(int)
    return out[spec.column_names]


def run_pipeline(input_dir: Path, run: str = "dev", data_dir: Path | None = None, fmt: str = "auto",
                 fail_on_quality: bool = True) -> dict:
    t0 = time.time()
    data_dir = Path(data_dir or config.DATA_DIR)
    fmt = resolve_format(fmt)
    raw_dir = data_dir / "raw" / run
    silver_dir = data_dir / "processed" / "silver"
    gold_dir = data_dir / "processed" / "gold"
    dq_dir = data_dir / "processed" / "dq"
    timings: dict = {}

    def stage(name: str):
        class _S:
            def __enter__(s):
                s.t = time.time()
                log.info("stage start: %s", name)

            def __exit__(s, *exc):
                timings[name] = round(time.time() - s.t, 3)
                log.info("stage done: %s (%.2fs)", name, timings[name])
        return _S()

    with stage("validate_raw"):
        raw_report = assert_valid_raw(Path(input_dir))
    with stage("land_bronze"):
        landing = land_bronze(Path(input_dir), raw_dir)
    with stage("load_raw"):
        raw = load_raw(raw_dir)
    with stage("silver_clean"):
        res = clean_readings(raw["energy_readings"], raw["facilities"], raw["weather_hourly"], raw["tariffs"],
                             raw["emission_factors"], raw["cooling_systems"])
        write_dataset(res.silver, silver_dir / "silver_readings", fmt, ["year", "month"])
        write_dataset(res.rejects, silver_dir / "silver_rejects", fmt)
    with stage("gold_aggregate"):
        daily = agg.daily_facility(res.silver)
        monthly = agg.monthly_facility(daily)
        write_dataset(daily, gold_dir / "gold_daily_facility", fmt, ["year", "month"])
        write_dataset(monthly, gold_dir / "gold_monthly_facility", fmt, ["year", "month"])
        write_dataset(agg.hourly_profile(res.silver), gold_dir / "gold_hourly_profile", fmt)
        write_dataset(agg.daily_weather(raw["weather_hourly"]), gold_dir / "gold_daily_weather", fmt)
        write_dataset(_typed(raw["facilities"], DIM_FACILITIES), gold_dir / "dim_facilities", fmt)
        write_dataset(_typed(raw["emission_factors"], DIM_EMISSION_FACTORS), gold_dir / "dim_emission_factors", fmt)
        write_dataset(_typed(raw["tariffs"], DIM_TARIFFS), gold_dir / "dim_tariffs", fmt)
    with stage("anomaly_detection"):
        anomalies = detect_anomalies(res.silver)
        write_dataset(anomalies, gold_dir / "gold_anomalies", fmt)
    with stage("cooling_model"):
        try:
            from analytics.cooling_model import train_and_evaluate

            model = train_and_evaluate(res.silver)
            (dq_dir).mkdir(parents=True, exist_ok=True)
            (dq_dir / "cooling_model.json").write_text(json.dumps(model.to_dict(), indent=2), encoding="utf-8")
        except ValueError as exc:  # too little data for a train/test split
            log.warning("cooling model skipped: %s", exc)
            (dq_dir / "cooling_model.json").unlink(missing_ok=True)
    with stage("quality_checks"):
        checks = run_quality_checks(gold_dir)

    comp = completeness_report(res.silver)
    report = {
        "run": run, "engine": "pandas", "format": fmt,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "raw_validation": raw_report, "landing": landing, "cleaning": res.stats,
        "completeness": {"facilities": len(comp), "mean_pct": round(float(comp["completeness_pct"].mean()), 3),
                         "missing_hours_total": int(comp["missing_hours"].sum())},
        "anomalies": {"total": int(len(anomalies)), "by_type": anomalies["anomaly_type"].value_counts().to_dict()},
        "quality_checks": checks, "timings_seconds": timings, "total_seconds": round(time.time() - t0, 3),
    }
    dq_dir.mkdir(parents=True, exist_ok=True)
    (dq_dir / "dq_report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    comp.to_csv(dq_dir / "completeness_by_facility.csv", index=False)
    catalog = {
        "engine": "pandas", "format": fmt, "run": run, "finished_at_utc": report["finished_at_utc"],
        "tables": {n: {"columns": s.all_names, "partitions": s.partition_names} for n, s in GOLD_TABLES.items()},
        "data_classification": "SYNTHETIC (simulated) operational data; tariffs/emission factors are illustrative estimates",
        "date_range": [str(res.silver["ts"].min()), str(res.silver["ts"].max())] if len(res.silver) else None,
    }
    (gold_dir / "_catalog.json").write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    if fail_on_quality:
        assert_quality(checks)
    log.info("pipeline complete in %.2fs; %d anomalies; quality: %s", report["total_seconds"], len(anomalies),
             {s: sum(1 for c in checks if c["status"] == s) for s in ("pass", "warn", "fail")})
    return report


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    p = argparse.ArgumentParser(description="GreenCompute India local (pandas) pipeline")
    p.add_argument("--input", default=str(config.SYNTHETIC_DIR / config.DEFAULT_RUN_NAME))
    p.add_argument("--run", default=config.DEFAULT_RUN_NAME)
    p.add_argument("--data-dir", default=str(config.DATA_DIR))
    p.add_argument("--format", default="auto", choices=["auto", "csv", "json", "parquet"])
    p.add_argument("--no-fail-on-quality", action="store_true")
    a = p.parse_args(argv)
    report = run_pipeline(Path(a.input), a.run, Path(a.data_dir), a.format, not a.no_fail_on_quality)
    print(json.dumps({"rows_in": report["cleaning"]["rows_in"], "rows_out": report["cleaning"]["rows_out"],
                      "rejected": report["cleaning"]["rows_rejected"], "anomalies": report["anomalies"]["total"],
                      "quality": {s: sum(1 for c in report["quality_checks"] if c["status"] == s) for s in ("pass", "warn", "fail")},
                      "seconds": report["total_seconds"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
