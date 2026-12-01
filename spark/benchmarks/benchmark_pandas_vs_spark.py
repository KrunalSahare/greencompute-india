"""Pandas vs PySpark benchmark. Every number is MEASURED by running the code; nothing is hardcoded.

Both engines execute the same workload on the same raw input directory:
    raw files -> validate/clean (Silver) -> daily + monthly aggregation with metrics (Gold) -> anomaly detection

Recorded per engine: wall time (total and per stage), peak resident memory of the process tree
(psutil), outputs (row counts) and a CORRECTNESS comparison of the two engines' Gold daily table.
Also recorded: dataset size, hardware and software versions.

Spark has JVM start-up and scheduling overhead, so on small data pandas is expected to win; Spark's
advantage appears when the data no longer fits comfortably in one machine's memory. The report
therefore separates Spark session start-up from job time.

Usage
  python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/dev --engines pandas,spark
  python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/bench --engines pandas --label sandbox
Spark engine options: --spark-master local[*] | spark://spark-master:7077
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from common.config import BENCHMARK_DIR
from common.env_info import PeakMemory, environment
from common.io import read_dataset
from common.logging_setup import configure_logging, get_logger
from common.schema import RAW_DATASETS
from pipeline import aggregation as agg
from pipeline.bronze import dataset_files, load_raw
from pipeline.cleaning import clean_readings
from analytics.anomaly_detection import detect_anomalies

log = get_logger("benchmark")
SUM_COMPARE = ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh", "cost_inr", "co2e_kg"]


def dataset_size(input_dir: Path) -> dict:
    files = [f for ds in RAW_DATASETS for f in dataset_files(input_dir, ds)]
    rows = sum(max(sum(1 for _ in open(f, "rb")) - 1, 0) for f in dataset_files(input_dir, "energy_readings")
               if f.suffix == ".csv") or None
    return {"files": len(files), "bytes": sum(f.stat().st_size for f in files), "readings_rows": rows}


def run_pandas(input_dir: Path) -> tuple[dict, pd.DataFrame, dict]:
    stages: dict = {}
    result: dict = {"engine": "pandas", "status": "ok"}
    with PeakMemory() as mem:
        t0 = time.perf_counter()
        try:
            t = time.perf_counter()
            raw = load_raw(input_dir)
            stages["load"] = time.perf_counter() - t
            t = time.perf_counter()
            res = clean_readings(raw["energy_readings"], raw["facilities"], raw["weather_hourly"], raw["tariffs"],
                                 raw["emission_factors"], raw["cooling_systems"])
            stages["silver_clean"] = time.perf_counter() - t
            t = time.perf_counter()
            daily = agg.daily_facility(res.silver)
            monthly = agg.monthly_facility(daily)
            stages["gold_aggregate"] = time.perf_counter() - t
            t = time.perf_counter()
            anomalies = detect_anomalies(res.silver)
            stages["anomaly_detection"] = time.perf_counter() - t
            result.update(silver_rows=len(res.silver), gold_daily_rows=len(daily), gold_monthly_rows=len(monthly),
                          anomalies=len(anomalies), rejects=int(res.stats["rows_rejected"]))
        except MemoryError:
            result["status"] = "failed: MemoryError (dataset does not fit in memory for pandas)"
            daily, anomalies = pd.DataFrame(), pd.DataFrame()
        result["total_seconds"] = round(time.perf_counter() - t0, 3)
    result["stages_seconds"] = {k: round(v, 3) for k, v in stages.items()}
    result["peak_memory_mb"] = mem.peak_mb
    return result, daily, {"anomalies": anomalies}


def run_spark(input_dir: Path, master: str, work: Path, shuffle_partitions: str = "8") -> tuple[dict, pd.DataFrame, dict]:
    from spark.analytics import anomaly_detection as sp_anom
    from spark.common.paths import Paths
    from spark.common.session import get_spark
    from spark.ingestion import bronze_ingest
    from spark.transformations import gold_aggregate, silver_clean

    base = work / "spark_base"
    for ds in RAW_DATASETS:  # raw/<dataset>/<files> layout expected by the jobs
        dst = base / "raw" / ds
        dst.mkdir(parents=True, exist_ok=True)
        for f in dataset_files(input_dir, ds):
            shutil.copy2(f, dst / f.name)
    paths = Paths(base.resolve().as_uri())
    fmt = {".csv": "csv", ".jsonl": "json", ".parquet": "parquet"}[dataset_files(input_dir, "energy_readings")[0].suffix]
    stages: dict = {}
    result: dict = {"engine": "spark", "status": "ok", "master": master}
    with PeakMemory() as mem:
        t0 = time.perf_counter()
        t = time.perf_counter()
        spark = get_spark("greencompute-benchmark", master, {"spark.sql.shuffle.partitions": shuffle_partitions})
        spark.range(1).count()  # force JVM + scheduler start-up so it is not attributed to the first job
        stages["session_startup"] = time.perf_counter() - t
        try:
            for name, fn in (("bronze_ingest", lambda: bronze_ingest.run(spark, paths, fmt)),
                             ("silver_clean", lambda: silver_clean.clean(spark, paths)),
                             ("gold_aggregate", lambda: gold_aggregate.run(spark, paths)),
                             ("anomaly_detection", lambda: sp_anom.run(spark, paths))):
                t = time.perf_counter()
                out = fn()
                stages[name] = time.perf_counter() - t
                if name == "silver_clean":
                    result["silver_rows"], result["rejects"] = out["rows_out"], out["rows_rejected"]
                if name == "gold_aggregate":
                    result["gold_daily_rows"], result["gold_monthly_rows"] = out["gold_daily_facility"], out["gold_monthly_facility"]
                if name == "anomaly_detection":
                    result["anomalies"] = out
        finally:
            spark.stop()
        result["total_seconds"] = round(time.perf_counter() - t0, 3)
    result["stages_seconds"] = {k: round(v, 3) for k, v in stages.items()}
    result["job_seconds_excluding_startup"] = round(sum(v for k, v in stages.items() if k != "session_startup"), 3)
    result["peak_memory_mb"] = mem.peak_mb
    gold = read_dataset(Path(paths.gold("gold_daily_facility").replace("file://", "")))
    an = read_dataset(Path(paths.gold("gold_anomalies").replace("file://", "")))
    return result, gold, {"anomalies": an}


def compare(pdf: pd.DataFrame, sdf: pd.DataFrame, extra_p: dict, extra_s: dict) -> dict:
    """Correctness: are the two engines' Gold daily tables the same?"""
    if pdf.empty or sdf.empty:
        return {"compared": False, "reason": "one engine produced no output"}
    key = ["facility_id", "reading_date"]
    p = pdf.sort_values(key).reset_index(drop=True)
    s = sdf.sort_values(key).reset_index(drop=True)
    out: dict = {"compared": True, "rows_equal": len(p) == len(s), "pandas_rows": len(p), "spark_rows": len(s)}
    if not out["rows_equal"] or not p[key].equals(s[key]):
        out["keys_equal"] = False
        return out
    out["keys_equal"] = True
    rel = {}
    for c in SUM_COMPARE + ["pue", "wue", "cue"]:
        a, b = p[c].to_numpy(float), s[c].to_numpy(float)
        denom = np.maximum(np.abs(a), 1e-12)
        rel[c] = float(np.nanmax(np.abs(a - b) / denom))
    out["max_relative_difference"] = rel
    out["all_within_1e-9"] = bool(all(v < 1e-9 for v in rel.values()))
    pa, sa = extra_p["anomalies"], extra_s["anomalies"]
    if len(pa) and len(sa):
        kp = set(zip(pa["facility_id"], pa["event_ts"], pa["anomaly_type"]))
        ks = set(zip(sa["facility_id"], sa["event_ts"], sa["anomaly_type"]))
        out["anomalies"] = {"pandas": len(kp), "spark": len(ks), "jaccard": len(kp & ks) / len(kp | ks) if kp | ks else 1.0}
    return out


def main(argv=None) -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True, help="generated dataset directory (e.g. data/synthetic/dev)")
    ap.add_argument("--engines", default="pandas,spark")
    ap.add_argument("--spark-master", default="local[*]")
    ap.add_argument("--shuffle-partitions", default="8")
    ap.add_argument("--label", default="run")
    ap.add_argument("--output-dir", default=str(BENCHMARK_DIR))
    a = ap.parse_args(argv)
    input_dir, engines = Path(a.input), [e.strip() for e in a.engines.split(",")]
    report: dict = {"label": a.label, "started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "dataset": {"path": str(input_dir), **dataset_size(input_dir)},
                    "environment": environment(a.spark_master if "spark" in engines else None), "results": {}}
    frames: dict = {}
    work = Path(tempfile.mkdtemp(prefix="gc_bench_"))
    try:
        if "pandas" in engines:
            log.info("running pandas engine")
            r, d, x = run_pandas(input_dir)
            report["results"]["pandas"], frames["pandas"] = r, (d, x)
        if "spark" in engines:
            log.info("running spark engine on %s", a.spark_master)
            r, d, x = run_spark(input_dir, a.spark_master, work, a.shuffle_partitions)
            report["results"]["spark"], frames["spark"] = r, (d, x)
        if "pandas" in frames and "spark" in frames:
            report["correctness"] = compare(frames["pandas"][0], frames["spark"][0], frames["pandas"][1], frames["spark"][1])
            pt, st = report["results"]["pandas"]["total_seconds"], report["results"]["spark"]["total_seconds"]
            report["observation"] = (f"pandas {pt}s vs spark {st}s end-to-end "
                                     f"(spark excluding JVM/session start-up: {report['results']['spark']['job_seconds_excluding_startup']}s). "
                                     "Interpret together with dataset size: Spark overhead dominates on small data.")
        else:
            report["note"] = "Single-engine run: no Pandas-vs-Spark comparison is available from this file."
    finally:
        shutil.rmtree(work, ignore_errors=True)
    out_dir = Path(a.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = out_dir / f"benchmark_{a.label}_{stamp}.json"
    path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("dataset", "results", "correctness", "observation", "note") if k in report}, indent=2, default=str))
    print(f"\nwritten: {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
