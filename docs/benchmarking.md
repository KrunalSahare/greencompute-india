# Benchmarking: pandas vs PySpark

**Status:** the harness is written. **Only pandas-only results exist.** There is no Spark measurement and no Pandas-vs-Spark comparison from the authoring
environment (no PySpark, 1 CPU core). Nothing below is invented; where a Spark result would go, it says so.

## What is measured

`spark/benchmarks/benchmark_pandas_vs_spark.py` runs the **same workload on the same raw input directory** with each engine:

```
raw files -> validate/clean (Silver) -> daily + monthly aggregation with metrics (Gold) -> anomaly detection
```
Recorded in `docs/benchmarks/benchmark_<label>_<timestamp>.json`:

| Item | How |
|---|---|
| Dataset size | files, bytes, readings rows |
| Execution time | wall time per stage and total (`time.perf_counter`); **Spark session start-up reported separately** (JVM + scheduler) and excluded from `job_seconds_excluding_startup` |
| Memory | peak resident memory of the process **tree** sampled every 50 ms (psutil), so the Spark JVM is included; a driver-side figure, not per-executor |
| Output correctness | Gold daily tables compared key-by-key: row equality, max relative difference per metric (`all_within_1e-9`), anomaly set Jaccard similarity |
| Environment | OS, CPU count, RAM, Python, pandas, numpy, pyspark, Java, Spark master |
| Failure | a `MemoryError` in pandas is recorded as a failed run, not hidden |

Spark is run through the same job functions that production uses (`bronze_ingest.run`, `silver_clean.clean`, `gold_aggregate.run`, `anomaly_detection.run`) against a local `file://` base. The Gold daily table is compared after reading it back with pandas (the compared table is small: facilities x days), not collected with `toPandas()`.

## How to run

```bash
python scripts/gcctl.py generate --facilities 20 --years 5 --output-format csv --name ref            # 876,000-row reference
python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/ref --engines pandas              # works today
pip install -r requirements-spark.txt                                                                       # needs Java 11/17
python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/ref --engines pandas,spark --spark-master "local[*]" --label laptop
# cluster run (inside the Docker network): --spark-master spark://spark-master:7077
python scripts/gcctl.py generate --facilities 500 --years 5 --output-format csv --name bench                 # 21.9M rows: minutes, several GB
python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/bench --engines spark --label bench21m   # pandas will likely not fit in RAM
```
Use `--engines pandas,spark` for a comparison; for the largest dataset run Spark alone first, then pandas only if you have the memory (it is recorded as a failure if it runs out).

## Actual results recorded so far (pandas only)

Environment: 1 CPU core, 3.9 GB RAM, Python 3.12.3, pandas 3.0.6, numpy 2.5.4, CSV input, no PySpark.

| Dataset | Readings rows | On disk | Total | Peak memory | load | clean | aggregate | anomalies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 20 facilities x 1 year | 174,155 | 26.5 MB | 1.86 s | 284 MB | 0.59 s | 0.71 s | 0.09 s | 0.47 s |
| 20 facilities x 5 years | 871,128 | 132.9 MB | 8.97 s | 1,146 MB | 2.85 s | 3.51 s | 0.36 s | 2.25 s |

Files: `docs/benchmarks/benchmark_sandbox-pandas-only_*.json`, `benchmark_sandbox-pandas-only-876k_*.json`.

**Reading the numbers.** Memory grew about 4x for 5x the rows (about 1.3 KB per row including intermediate frames). Extrapolating linearly to 21.9 million rows suggests
a pandas run would need tens of GB. **That is an extrapolation from two data points, not a measurement.**

## Spark results

| Dataset | Spark total | Spark excl. start-up | Peak memory | Correct vs pandas |
|---|---|---|---|---|
| any | **not measured** | **not measured** | **not measured** | **not measured** |

## Interpreting results when you have them

* On a few hundred thousand rows expect pandas to be **faster**: Spark pays JVM start-up, planning, shuffles and file-commit overhead (the harness reports start-up separately to make this visible).
* Spark's advantage shows when data exceed one machine's memory or when more cores/executors are available; on a single 1-2 core container the two may be similar even at millions of rows.
* Parquet input/output (needs pyarrow) is considerably smaller and faster than CSV for both engines; compare like with like.
* Set `--shuffle-partitions` to a small number (default 8) for small inputs; the Spark default of 200 is wasteful on a laptop.
* Warm caches and background load affect timings; repeat runs and keep the JSON files.
