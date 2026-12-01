# PROJECT_STATUS

Last updated: end of the initial build session. This file is the source of truth for **what has actually been run**.
Nothing is marked as working because files exist. Evidence is named for every row.

## How the project was built and verified

The project was authored in an **isolated Linux sandbox**: 1 CPU core, 3.9 GB RAM, Python 3.12.3, pandas 3.0.6,
numpy 2.5.4, **no network, no Docker, no PySpark, no pyarrow, no pytest, no Streamlit/Plotly, no PowerShell**.
Consequences:

* Anything that needs only numpy/pandas/stdlib was **executed for real** (generator, validation, metrics, anomaly detection,
  simulator, pipeline, benchmarks of the pandas side).
* Parts that need an external service were verified **against stand-ins** (SQLite, an in-process fake WebHDFS server, an Airflow
  stub, a Streamlit stub, dry-run command generation). Stand-ins prove *our logic*, not that the real service accepts it.
* Everything else is **written but never executed**.
* Test runner: `pytest` could not be installed offline, so the real pytest-style test files were executed with a small
  stand-in runner (`tools/sandbox_runner/`). **Real `python -m pytest` has not been run.** Run it yourself first.

### Status legend

| Label | Meaning |
|---|---|
| **TESTED** | Executed in the sandbox; behaviour checked against hand-computed values, injected ground truth or real outputs |
| **PARTIAL** | Logic tested against a named stand-in; the real service/library was **not** used |
| **UNTESTED** | Written carefully, never executed. Expect to fix small problems on first run |
| **PENDING** | Not implemented |

### Last recorded test run (sandbox, stand-in runner)

`docs/test_runs/sandbox_test_run.txt`: **223 passed, 0 failed, 7 skipped** (about 25 s). The 7 skipped are the PySpark
parity tests (`tests/test_spark_jobs.py`), which need PySpark and Java.

| Test file | Passed | Covers |
|---|---:|---|
| test_generator | 13 | reproducibility, volumes, formats, physics, provenance, stale-file regression |
| test_metrics | 16 | PUE/WUE/CUE/shares/cost/emissions, units, edge cases |
| test_cleaning | 29 | every validation rule + exact recovery of injected faults |
| test_aggregation | 6 | ratio-of-sums, daily to monthly reconciliation, weighting |
| test_anomaly_detection | 9 | detector behaviour; precision/recall vs ground truth |
| test_scenarios | 16 | simulator arithmetic, validation |
| test_cooling_model | 5 | time-based hold-out, naive-baseline comparison |
| test_pipeline_e2e | 12 | full pipeline, idempotency, landing, QC gate |
| test_hive_sqlite | 20 | DDL consistency; all 8 queries run on real Gold output |
| test_hdfs_client | 7 | WebHDFS client vs fake NameNode/DataNode |
| test_mysql_loader | 11 | real schema.sql (translated) in SQLite: keys, FKs, CHECKs, upserts |
| test_kafka_messages | 7 | message contracts, replay, streaming-vs-batch rule parity |
| test_airflow_dags | 8 | DAG wiring (stub), task functions |
| test_gcctl | 16 | command construction, compose/config validation |
| test_dashboard_data | 14 | dashboard data service |
| test_dashboard_smoke | 11 | every page executed on real data with a stub Streamlit |
| test_connectors | 17 | provenance rules, verified-capacity gate |
| test_spark_jobs | 6 (+7 skipped) | static distributed-processing rules; Spark parity (skipped) |

Mutation checks were also run (deliberately breaking dedupe, PUE, the anomaly baseline, monthly PUE, a dashboard column, a
chart signature, and adding a `toPandas()`); the suite failed each time and passed again once restored.

---

## Component matrix

### Core pipeline (no external services)

| Component | Status | Evidence / notes |
|---|---|---|
| Synthetic data generator (`--facilities --years --start-date --output-format --seed`) | **TESTED** | Same seed gives byte-identical files; reference volumes 876,000 / 21,900,000 verified arithmetically; 876k-row dataset actually generated (6.4 s). 21.9M rows **not** generated here. |
| Output formats CSV, JSON Lines | **TESTED** | CSV and JSONL give identical pipeline results |
| Output format **Parquet** | **UNTESTED** | pyarrow not installed; code path fails with a clear message when pyarrow is missing (tested) |
| Anomaly / fault injection + ground-truth log | **TESTED** | 9 fault types; ground truth in a separate file |
| Raw validation, Bronze landing (checksums, manifest, prune) | **TESTED** | Includes regression tests for stale files |
| Cleaning / validation (11 rules) | **TESTED** | Recovers injected faults **exactly** (51/51 timestamps, 95/95 duplicates, 42/42 unit errors, 54/54 totals, 108/108 sensor faults on the dev dataset) |
| Metrics (PUE, WUE, CUE, cooling share, renewable share, cost, emissions) | **TESTED** | Hand-computed values; unit conversions; NaN/negative policy |
| Gold aggregation (hourly to daily to monthly) | **TESTED** | Monthly equals daily equals silver totals; ratios from sums |
| Anomaly detection (explainable statistics) | **TESTED** | See "Measured detector quality" below |
| Scenario simulator | **TESTED** | Hand-computed scenarios |
| Cooling analysis + regression model | **TESTED** | Time-based hold-out; metrics reported **on synthetic data only** |
| End-to-end local pipeline + idempotent re-run | **TESTED** | 13 quality checks pass; re-run leaves outputs identical |
| Pandas benchmark (pandas side only) | **TESTED** | Real measurements, see below |

### Big Data layer

| Component | Status | Evidence / notes |
|---|---|---|
| Spark jobs: bronze, silver, gold, anomalies | **UNTESTED** | Compile-checked; static rules tested (no `toPandas`, no UDFs, bounded `collect`). Parity suite written, **skipped here** |
| Spark vs pandas output equivalence | **UNTESTED** | `tests/test_spark_jobs.py` will check it on your machine |
| **Pandas vs PySpark benchmark** | **PENDING (measurement)** | Script is written; **no Spark number exists**. Only pandas-only results are recorded |
| Spark Structured Streaming from Kafka | **UNTESTED** | `spark/streaming/kafka_stream.py` |
| HDFS in Docker (NameNode/DataNode) | **UNTESTED** | `docker-compose.yml` profile `bigdata`; never started |
| WebHDFS client + upload/export logic | **PARTIAL** | Tested against an in-process fake that implements the documented REST semantics |
| `hdfs dfs` upload/inspect commands | **UNTESTED** | Built by `scripts/gcctl.py`; command text unit-tested only |
| Hive DDL | **PARTIAL** | Generated from the same schema as the Spark/pandas outputs; consistency tested. **HiveServer2 has never accepted it** |
| Hive queries Q1-Q8 | **PARTIAL** | Executed in SQLite against real Gold output; results cross-checked with pandas. **HiveQL dialect/engine not exercised** |
| Hive Q9 partition-pruning demo | **UNTESTED** | HiveQL-only (`EXPLAIN DEPENDENCY`) |
| Airflow DAGs (`local`, `bigdata`) | **PARTIAL** | Wiring tested with a stub; **real Airflow has never loaded them** |
| Airflow task functions (idempotent dataset step, failure callback, silver QC gate) | **TESTED** | Real code, fake HDFS |
| Kafka message contracts, replay, streaming spike rule | **TESTED** | Streaming rule flags exactly the same hours as the batch detector |
| Kafka topics / producer / consumer groups / offsets / commits | **UNTESTED** | No broker available |
| MySQL schema + loader | **PARTIAL** | Real `schema.sql` mechanically translated to SQLite: keys, FKs, CHECKs, cascades, upserts, idempotency tested. **MySQL syntax never run** |
| Docker Compose (profiles, volumes, health checks) | **UNTESTED** | YAML structure validated (profiles, dependencies, no hardcoded secrets); containers never started |
| Docker image tags (`apache/hadoop:3.3.6`, `apache/spark:3.5.1-python3`, `apache/hive:4.0.0`, `apache/kafka:3.7.0`, `apache/airflow:2.9.3-python3.10`, `mysql:8.0`) | **UNTESTED** | Chosen from memory; verify they exist and pull |

### Application and tooling

| Component | Status | Evidence / notes |
|---|---|---|
| Dashboard data service (filters, roll-ups, heatmaps, baselines) | **TESTED** | 14 tests on real Gold output |
| Streamlit pages (6 + home) | **PARTIAL** | Every page executed on real data with a stub Streamlit; empty selections, narrow ranges and missing data handled. **Real rendering and visual quality never seen** |
| Plotly charts | **UNTESTED** | Built against mocks in the sandbox; real Plotly not installed |
| Dashboard screenshots | **PENDING** | None exist; add after your first run |
| `scripts/gcctl.py` (cross-platform control) | **PARTIAL** | Command construction tested via `--dry-run`; the real `docker compose` calls never ran. Found and fixed a pass-through bug through tests |
| Bash scripts (`scripts/linux/*.sh`) | **PARTIAL** | `bash -n` syntax-checked; `quickstart.sh` executed end to end (without the dashboard) |
| PowerShell scripts (`scripts/windows/*.ps1`) | **UNTESTED** | **Not executed and not even syntax-checked** (no PowerShell here) |
| Public-data connectors + verified-capacity gate | **TESTED** | Against a local HTTP server and files. **No real public source was contacted** |
| Real public datasets (CEEW, PIB, CERC, CPCB, data.gov.in, IEA) | **PENDING** | No network. Registry + connectors + manual-ingest path exist; **no real figure is shown anywhere** |
| AWS (S3 layout, IAM policy, Athena DDL) | **UNTESTED** | Documentation and generated artefacts only (`docs/aws_deployment.md`) |

---

## Measured results (all from real executions in the sandbox)

### Pandas-only benchmark (no Spark; 1 CPU core, 3.9 GB RAM, Python 3.12.3, pandas 3.0.6, numpy 2.5.4)

| Dataset | Readings rows | On disk (CSV) | Total time | Peak memory | load / clean / aggregate / anomalies |
|---|---:|---:|---:|---:|---|
| 20 facilities x 1 year | 174,155 | 26.5 MB | 1.86 s | 284 MB | 0.59 / 0.71 / 0.09 / 0.47 s |
| 20 facilities x 5 years (the 876,000 reference volume) | 871,128 | 132.9 MB | 8.97 s | 1,146 MB | 2.85 / 3.51 / 0.36 / 2.25 s |

Raw files: `docs/benchmarks/`. **This is not a Pandas-vs-Spark comparison.** Peak memory grew roughly linearly with rows
(about 1.3 KB per row), so a 21.9-million-row run would plausibly need on the order of tens of GB in pandas. That is an
**extrapolation, not a measurement**; the 21.9M-row dataset was never generated or processed here.

### Measured detector quality (synthetic data with injected faults)

Tuned on seed 42, validated on unseen seed 11 (10 facilities x 2 years each).

| Measure | Seed 42 (tuned) | Seed 11 (unseen) |
|---|---:|---:|
| Event recall: energy spike / cooling fault / water anomaly / missing hours | 1.00 / 1.00 / 1.00 / 0.997 | 1.00 / 1.00 / 0.985 / 0.995 |
| Hour-level precision | 1.00 | 1.00 |
| Hour-level recall (spike / cooling / water) | 1.00 / 0.988 / 0.969 | 0.993 / 0.98 / 0.965 |
| False alarms on clean data (seed 7, 175,200 hours) | 0 | n/a |

The first untuned version flagged ~3,700 events against ~190 injected: recall looked perfect but precision was poor
(typical weather drift scored above 4 sigma). The per-metric std floors in `common/anomaly_params.py` fixed this.
**Caveat:** injected faults are strong (1.2x to 8x). This says little about subtle real-world faults.

### Bugs found by testing during the build (all fixed)

* Anomaly detector precision problem (above).
* `gcctl generate --facilities N` failed (argparse `REMAINDER` quirk).
* **Stale files:** regenerating into an existing folder left old year files that were then rejected as "unknown facility"
  (quickstart showed 52,170 of 121,915 rows rejected). Generator now clears its outputs; landing prunes stale files;
  validation rejects mixed formats.
* Quality gate failed on perfectly clean data (empty anomaly table is valid).
* Validation crashed on a malformed file instead of reporting it.
* Dashboard provenance lookup ignored the loaded data directory.
* Dashboard: wrong dictionary key in the heatmap selector and severity sorted alphabetically (caught by inspection before the smoke test).

---

## Known risks and limitations (read before relying on anything)

1. **Spark code has never run.** The most likely first-run problems are API details (a column type, a join condition). The
   parity suite is designed to find them: `pip install -r requirements-spark.txt` (needs Java 11/17) then
   `python -m pytest tests/test_spark_jobs.py`.
2. **Tested on one software stack only** (Python 3.12, pandas 3.0, numpy 2.5). The code targets pandas >= 2.1, and the Spark
   Docker image uses Python 3.10 with pandas 2.x; the pandas-2 path is unverified. The test suite will tell you.
3. **Hive in Docker:** the embedded-Derby HiveServer2 with local-mode MapReduce is configured from memory. If queries fail to
   execute (as opposed to parse), see `docs/troubleshooting.md` (execution engine).
4. **Hive metadata is ephemeral** (embedded Derby, no volume). After recreating the Hive container run `gcctl hive setup` again; tables are external, so no data is lost.
5. **Memory:** the `bigdata` profile is budgeted at about 8.5 GB of container limits; give Docker Desktop at least 8 GB (10 GB with Airflow). See the README memory table for low-memory settings.
6. **Dev-only security settings:** HDFS permission checks off, HiveServer2 NOSASL, Airflow standalone, MySQL port published. Do not expose these to a network.
7. **Simulation limits:** all operational data is synthetic; tariffs and the grid emission factor are illustrative and labelled unverified; renewable electricity is treated as zero-emission; results are not evidence about real facilities.
8. **Anomaly detection** flags upward deviations only and was evaluated on injected, fairly strong faults.
9. **Skipped by design:** no Pandas-vs-Spark numbers, no 21.9M-row run, no real public datasets, no dashboard screenshots.

## Checklist

- [x] Repository structure, `.env.example`, `.gitignore`, `.gitattributes`, requirements files
- [x] Synthetic generator, provenance manifest, ground-truth log (TESTED)
- [x] Validation + Bronze/Silver/Gold local pipeline (TESTED)
- [x] PUE/WUE/CUE + all metrics (TESTED)
- [x] Anomaly detection + measured quality (TESTED)
- [x] Scenario simulator (TESTED)
- [x] Cooling analysis + optional regression model (TESTED)
- [x] Pandas benchmark side (TESTED); Spark side written
- [x] Spark jobs, Hive DDL/queries, HDFS tooling, Airflow DAGs, Kafka, MySQL schema/loader, Docker profiles (written; see matrix)
- [x] Dashboard (data layer TESTED; pages PARTIAL)
- [x] Documentation (README, architecture, data sources, Hadoop, benchmarking, anomaly detection, AWS, troubleshooting)
- [ ] **You:** run real pytest, run Spark parity tests, start the Docker profiles, run `bigdata verify`, run the PowerShell scripts, open the dashboard
- [ ] **You:** run the Pandas-vs-Spark benchmark and record real numbers
- [ ] **You:** ingest real public datasets and replace the illustrative tariffs / emission factors
- [ ] Add dashboard screenshots
