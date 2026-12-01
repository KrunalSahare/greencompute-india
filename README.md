# GreenCompute India

**Data engineering and environmental intelligence for data-centre energy, water and carbon.**
A Big Data project covering ingestion, distributed storage (HDFS), distributed processing (Spark), warehousing (Hive),
orchestration (Airflow), analytics and a Streamlit dashboard, with a dependency-light pandas engine that runs anywhere.

> **Read this first: what is and is not verified.** The project was built in a sandbox with no Docker, Spark, Hive, Kafka,
> Airflow, MySQL, Streamlit, Plotly or PowerShell. The core pipeline, data generator, validation, metrics, anomaly
> detection and simulator were **executed and tested** (223 tests, 0 failures). The Big Data services were written carefully
> but **have not been run**. Every component's status, with evidence, is in [`PROJECT_STATUS.md`](PROJECT_STATUS.md).
> The first thing to do on your machine is run the tests and `gcctl bigdata verify` (sections 16 to 18).
>
> **All operational data is synthetic.** Nothing here is a measurement, nothing belongs to a real facility or operator,
> and tariffs / emission factors are illustrative assumptions labelled as such in every file and on every dashboard page.

## Contents

1. [Overview](#1-overview) · 2. [Problem statement](#2-problem-statement) · 3. [Objectives](#3-objectives) · 4. [Features](#4-features)
· 5. [Architecture](#5-system-architecture) · 6. [Technology stack](#6-technology-stack) · 7. [Data sources and generation](#7-data-sources-and-data-generation-methodology)
· 8. [Database schema](#8-database-schema) · 9. [Big Data architecture](#9-big-data-architecture) · 10. [Hadoop and HDFS](#10-hadoop-and-hdfs-setup)
· 11. [Spark workflow](#11-spark-processing-workflow) · 12. [Hive](#12-hive-tables-and-queries) · 13. [Airflow](#13-airflow-pipeline)
· 14. [Kafka](#14-kafka-integration-optional) · 15. [Dashboard](#15-dashboard) · 16. [Installation](#16-installation)
· 17. [Execution](#17-execution-instructions) · 18. [Testing](#18-testing-instructions) · 19. [Benchmarking](#19-benchmarking-methodology-and-actual-results)
· 20. [Limitations](#20-limitations-and-future-improvements)

Also: [`docs/architecture.md`](docs/architecture.md) (Mermaid diagrams) · [`docs/data_sources.md`](docs/data_sources.md) ·
[`docs/hadoop.md`](docs/hadoop.md) · [`docs/anomaly_detection.md`](docs/anomaly_detection.md) ·
[`docs/benchmarking.md`](docs/benchmarking.md) · [`docs/aws_deployment.md`](docs/aws_deployment.md) ·
[`docs/troubleshooting.md`](docs/troubleshooting.md)

---

## Quick start (about 5 minutes, no Docker, no Java)

**Windows (PowerShell 5.1+)**
```powershell
powershell -ExecutionPolicy Bypass -File scripts\windows\setup.ps1      # venv + dependencies + .env
.\.venv\Scripts\Activate.ps1
python scripts\gcctl.py generate --facilities 10 --years 2 --seed 42 --name dev   # 175k hourly rows
python scripts\gcctl.py local-pipeline --run dev                                  # Bronze -> Silver -> Gold
python scripts\gcctl.py dashboard                                                 # http://localhost:8501
```
**Linux / macOS**
```bash
bash scripts/linux/setup.sh && source .venv/bin/activate
python scripts/gcctl.py generate --facilities 10 --years 2 --seed 42 --name dev
python scripts/gcctl.py local-pipeline --run dev
python scripts/gcctl.py dashboard
```
One-shot verification of the core (tests + generate + pipeline + quality checks):
`powershell -File scripts\windows\verify.ps1` or `bash scripts/linux/verify.sh`.

---

## 1. Overview

GreenCompute India processes hourly facility-level readings (IT, cooling and other energy, water, renewable electricity,
temperature, humidity, tariff) and produces sustainability metrics: **PUE, WUE, CUE**, cooling share, renewable share and
electricity cost. It detects anomalies, analyses cooling behaviour and lets users simulate efficiency improvements.

The same logic is available through two interchangeable engines that write the **same Gold schema**:

| Engine | Needs | Role |
|---|---|---|
| **pandas** (`pipeline/`) | numpy, pandas | Works on any laptop; the reference implementation that is fully tested |
| **Spark** (`spark/`) | Docker (HDFS + Spark + Hive) or local PySpark | The distributed implementation; reads/writes HDFS, feeds Hive |

The dashboard reads Gold from either engine.

## 2. Problem statement

Data centres consume substantial electricity, and cooling can consume large amounts of water. With India's growing digital
infrastructure, the energy use, cooling efficiency, water use and carbon footprint of facilities (initially Mumbai and Navi
Mumbai, expandable to other hubs) matter. This project is a data-engineering platform that analyses those patterns using Big
Data technologies, without fabricating real operational measurements.

## 3. Objectives

* Demonstrate the full lifecycle: **ingestion, distributed storage, distributed processing, warehousing, orchestration, analytics, visualisation**.
* Keep a strict separation between raw (Bronze), cleaned (Silver) and aggregated (Gold) data.
* Be explicit about provenance: every dataset is labelled measured / publicly reported / estimated / simulated.
* Be reproducible: seeds, Docker profiles, pinned versions, scripts for Windows and Linux.
* Be honest about verification (see `PROJECT_STATUS.md`).

## 4. Features

* Configurable, reproducible synthetic generator (hourly data, 5 cooling technologies, 8 cities, weather, tariffs, emission factors, renewables), with injected faults and a separate ground-truth log
* 11 documented data-quality rules (timestamps, duplicates, unit errors Wh vs kWh, invalid values, energy reconciliation, imputation) with per-row flags
* Bronze / Silver / Gold layers, partitioned by year and month
* PUE, WUE, CUE, cooling share, renewable share, electricity cost, gross and net CO2e, all from reusable, tested functions
* Explainable anomaly detection (same-hour rolling baseline, z-scores, severity, plain-language evidence)
* Cooling analysis and an optional regression model with a time-based hold-out
* Scenario simulator (PUE, IT demand, cooling efficiency, renewable share, water) with baseline vs proposed
* Spark jobs, Hive tables and queries, HDFS tooling, Airflow DAGs, optional Kafka streaming, MySQL for relational records
* Streamlit + Plotly dashboard with provenance banner, city / facility / date filters and loading and error states
* Pandas-vs-Spark benchmark harness that records real measurements

## 5. System architecture

```mermaid
flowchart TD
  A[Data sources<br/>synthetic generator · public datasets via connectors · optional Kafka] --> B[Ingestion<br/>Python scripts]
  B --> C[(Raw / landing<br/>CSV · JSONL · Parquet<br/>HDFS /greencompute/raw)]
  C --> D[Bronze<br/>validated copy + manifest<br/>Spark: all-string Parquet]
  D --> E[Silver<br/>cleaned, repaired, enriched<br/>Parquet partitioned year/month]
  E --> F[Gold<br/>daily + monthly metrics<br/>hourly profile · anomalies · dimensions]
  F --> G[(Hive external tables<br/>HiveQL analytics)]
  F --> H[MySQL<br/>daily/monthly summaries<br/>app records]
  F --> I[Streamlit + Plotly dashboard]
  J[Airflow] -. orchestrates .-> B & D & E & F & G
```
More diagrams (DAG, ER model, Gold tables) are in [`docs/architecture.md`](docs/architecture.md).

**Layer to path mapping**

| Layer | Local (pandas engine) | HDFS (Spark engine) |
|---|---|---|
| Raw / landing | `data/raw/<run>/` (with `_manifest.json`) | `/greencompute/raw/<dataset>/` |
| Bronze | landing zone itself | `/greencompute/processed/bronze/<dataset>/` (Parquet, strings + ingest metadata) |
| Silver | `data/processed/silver/silver_readings/year=Y/month=M/` | `/greencompute/processed/silver/silver_readings/` |
| Gold | `data/processed/gold/<table>/` | `/greencompute/analytical/gold/<table>/` |
| DQ reports | `data/processed/dq/` | `/greencompute/analytical/dq/` |

MySQL holds metadata, dimensions, **daily/monthly** summaries and application records. The hourly history stays in HDFS/Hive,
so MySQL does not replace the distributed layer.

## 6. Technology stack

Every component has a purpose; none is included only to inflate the list.

| Technology | Purpose here | Status |
|---|---|---|
| Python, NumPy, pandas | Generator, validation, metrics, pandas engine, dashboard data layer | tested |
| PySpark / Spark SQL | Distributed ETL: ingest, clean, join, aggregate, window-function anomaly detection | written |
| SQL (HiveQL, MySQL) | Analytical queries (Hive), relational schema (MySQL) | partly tested via SQLite |
| Hadoop HDFS | Distributed raw/processed/analytical storage; block storage demonstration | written |
| Apache Hive | SQL warehouse layer: external partitioned tables over Parquet | written |
| Apache Airflow | Orchestrates generate, validate, upload, Spark, Hive, quality gates | written |
| Apache Kafka (optional) | Streaming replay of sensor readings, consumer groups, offsets | partly tested |
| MySQL | Relational metadata, daily/monthly summaries, saved scenarios | partly tested via SQLite |
| CSV / JSON / Parquet | Raw interchange (CSV, JSONL) and analytical storage (Parquet) | CSV/JSON tested |
| Streamlit, Plotly | Dashboard | partly tested via stubs |
| AWS S3 / EC2 / IAM (+ Glue/Athena) | Cloud readiness: s3a:// base URI, IAM policy, Athena DDL | documentation only |
| Git / GitHub, Docker, Docker Compose, pytest | Repository, reproducible infrastructure (profiles), tests | compose unverified |

## 7. Data sources and data-generation methodology

Full detail: [`docs/data_sources.md`](docs/data_sources.md).

**Classification labels** used in every file: `measured`, `publicly_reported`, `estimated`, `simulated`.

| Dataset | Label | Origin |
|---|---|---|
| Hourly energy / water / renewable readings | simulated | Physical model in `ingestion/generators/readings.py` |
| Weather (hourly, per city) | simulated | Parametric seasonal + diurnal + monsoon climatology (not IMD observations) |
| Facilities | simulated | Fictional; names are `Synthetic Facility ...` |
| Cooling technology parameters | simulated | Illustrative model coefficients |
| Electricity tariffs | estimated | **Illustrative**, not taken from any tariff order |
| Grid emission factor | estimated | **Illustrative**, ~0.7 kgCO2e/kWh trajectory, not copied from CEA; `verified=false` |

**The model.** IT load = capacity x utilisation (diurnal cycle, weekday effect, slow growth, autocorrelated noise). Cooling =
IT x (base ratio + temperature term + humidity term) with technology-specific coefficients. Water scales with IT load, a
technology-specific L/kWh and temperature. Renewable = PPA share + on-site solar (daylight x cloud, weaker in the monsoon).
Faults injected at configurable rates: energy spikes, cooling faults, water leaks, sensor faults, Wh-instead-of-kWh unit errors,
inconsistent totals, missing hours and gaps, duplicates, unparseable timestamps. The truth is written to
`anomaly_ground_truth.csv`, never into the readings.

**Volumes.** `--years N` means N x 365 days, so the reference volumes match exactly:
`20 x 24 x 365 x 5 = 876,000` and `500 x 24 x 365 x 5 = 21,900,000` nominal rows (actual rows differ slightly because of injected
missing hours and duplicates; the 20-facility run produced 871,128). Facility *i* depends only on (seed, i), so a larger dataset
starts with the same facilities as a smaller one. The default (10 facilities x 2 years, 175k rows) takes about 2 seconds; the 21.9M-row dataset
is generated only on request.

```bash
python scripts/gcctl.py generate --facilities 20  --years 5 --output-format parquet --name ref      # 876,000 rows
python scripts/gcctl.py generate --facilities 500 --years 5 --output-format parquet --name bench    # 21.9M rows (minutes; needs pyarrow)
```
Options: `--facilities --years --days --start-date --output-format csv|json|parquet --seed --cities --anomaly-scale --no-anomalies --name`.

**Public data.** CEEW, PIB, CERC, CPCB, data.gov.in and the IEA are listed in `ingestion/connectors/public_data.py` as candidate
sources. None of them was contacted (no network while building), none is expected to publish hourly facility telemetry, and
**no real figure appears anywhere in the project**. The connector framework fetches a CSV from a URL (and fails loudly if it
cannot) or ingests a file you downloaded, and only a source with a URL, an as-of date and a real classification can be marked
*verified*. The dashboard shows "installed capacity (verified): not available" until you ingest one.

## 8. Database schema

`mysql/schema.sql` (database `greencompute_india`, MySQL 8): `cooling_systems`, `carbon_factors`, `electricity_tariffs`,
`data_centres`, `energy_consumption`, `water_consumption`, `renewable_energy`, `weather_data`, `sustainability_metrics`,
`simulation_scenarios`, plus `pipeline_runs`. Primary and composite keys, foreign keys (with `ON DELETE CASCADE` for facility
summaries), CHECK constraints (e.g. `total_kwh >= it_kwh`, `pue >= 1`, month 1-12, provenance labels), indexes on city, date and
year-month.

`seed.sql` is generated from code (`python scripts/generate_seed_sql.py`) and contains reference data only. Load pipeline outputs with
`python scripts/gcctl.py mysql load`. Credentials come only from `.env` (`MYSQL_PASSWORD` has no default; `gcctl up core` refuses to start the core profile without it).

## 9. Big Data architecture

```mermaid
flowchart LR
  subgraph Docker network
    NN[NameNode<br/>namespace + block map] --- DN[DataNode<br/>block storage]
    SM[Spark master] --- SW[Spark worker]
    HV[HiveServer2<br/>external tables]
  end
  SW <-- hdfs://namenode:8020 --> DN
  HV -- reads Parquet --> DN
  AF[Airflow] -- spark-submit / WebHDFS / PyHive --> SM & NN & HV
```
Spark reads and writes `hdfs://` URIs; Hive tables are **external** tables over the Parquet that Spark writes, partitioned by year and
month; Airflow orchestrates and never processes data itself.

**Partitioning.** Silver, `gold_daily_facility` and `gold_monthly_facility` are partitioned by `year, month`: analytical queries
almost always filter on time, so Hive/Spark read only the matching directories, and one partition per month keeps files large enough
for HDFS. Finer partitioning (by day or facility) would create many small files, which HDFS handles poorly.

**Distributed-processing rules enforced by tests:** no `toPandas()`, no Python UDFs, `collect()` only on a 3-row aggregate; reference
tables are broadcast-joined; anomaly detection uses window functions.

## 10. Hadoop and HDFS setup

Details and an inspection walkthrough: [`docs/hadoop.md`](docs/hadoop.md).

```bash
cp .env.example .env                       # Windows: copy .env.example .env   (set MYSQL_* only if you use the core profile)
python scripts/gcctl.py up bigdata         # NameNode, DataNode, Spark master+worker, Hive   (UNTESTED: first run may need fixes)
python scripts/gcctl.py hdfs init          # creates /greencompute/{raw,processed/bronze,processed/silver,analytical/gold,analytical/dq,checkpoints}
python scripts/gcctl.py hdfs put --run dev # uploads data/synthetic/dev/* to /greencompute/raw/<dataset>/
python scripts/gcctl.py hdfs ls            # list
python scripts/gcctl.py hdfs verify        # dfsadmin -report, du, fsck -files -blocks -locations
```
* **NameNode** stores the file-system namespace and the map of which blocks make up each file; **DataNodes** store the blocks. Block size is set to 16 MB (default 128 MB) so that even the small development files span several blocks and `fsck` shows block storage. Replication is 1 (one DataNode).
* NameNode UI and WebHDFS: http://localhost:9870. Dev settings: permission checks disabled.

## 11. Spark processing workflow

| # | Job (`spark/...`) | Does |
|---|---|---|
| 1 | `ingestion/bronze_ingest.py` | Read raw CSV/JSONL/Parquet from HDFS, keep everything as strings, add `_source_file` and `_ingest_ts`, write Bronze Parquet |
| 2-6 | `transformations/silver_clean.py` | Parse and validate timestamps, deduplicate, validate units, handle missing/invalid values, reconcile energy, join facility metadata + weather + tariffs + emission factors, write Silver partitioned by year/month, write rejects and stats |
| 7-9, 11 | `transformations/gold_aggregate.py` | Hourly to daily, daily to monthly, hourly profile, daily weather, dimensions; sustainability metrics; Parquet export |
| 10 | `analytics/anomaly_detection.py` | Window-function baselines and z-scores; gaps with `lag()` |
| opt. | `streaming/kafka_stream.py` | Structured Streaming from Kafka, event-time windows, watermark, checkpoints |
| bench | `benchmarks/benchmark_pandas_vs_spark.py` | Both engines on the same input |

Run: `python scripts/gcctl.py spark all` (or one of `bronze|silver|gold|anomalies`). The Spark and pandas engines implement the same
rules and thresholds (`common/dq_rules.py`, `common/anomaly_params.py`); `tests/test_spark_jobs.py` checks they agree.

## 12. Hive tables and queries

`hive/ddl/*.sql` is **generated** from `common/schema.py` (the same specs that define pipeline outputs), so DDL cannot drift:
```bash
python scripts/generate_ddl.py --check    # fails if the committed DDL is stale
python scripts/gcctl.py hive setup        # create database, external tables, MSCK REPAIR TABLE
python scripts/gcctl.py hive query q3     # run an analytical query
python scripts/gcctl.py hive query q9 --hivevar year=2024 --hivevar month=3   # partition-pruning demo
python scripts/gcctl.py hive shell
```
| Query | Analysis |
|---|---|
| q1 | Monthly electricity consumption by facility |
| q2 | Highest energy-consuming facilities |
| q3 | PUE by city (ratio of sums) |
| q4 | Water consumption and WUE by cooling type |
| q5 | Carbon emission trend with month-over-month change |
| q6 | Renewable electricity share by month |
| q7 | Unusual energy patterns (anomaly concentration; facility-months deviating >15%) |
| q8 | Year-over-year energy change (`LAG` over same calendar month) |
| q9 | Partition pruning with `EXPLAIN DEPENDENCY` (HiveQL only) |

**Verification level:** q1-q8 were executed against the real Gold output through SQLite and cross-checked with pandas. They have not been run on Hive.

## 13. Airflow pipeline

Two DAGs in `airflow/dags/`:

* `greencompute_local_pipeline`: `generate_data >> validate_raw >> run_pipeline >> quality_checks >> prepare_dashboard` (pandas, **no Hadoop/Spark needed**).
* `greencompute_bigdata_pipeline`: `generate_data >> validate_raw >> hdfs_upload >> spark_bronze >> spark_silver >> silver_quality_gate >> [spark_gold, spark_anomalies] >> hive_* >> export_gold >> quality_checks >> prepare_dashboard`. The Hive branch is optional (`GC_ENABLE_HIVE=false`).

Retries (2), failure callback writing `data/processed/dq/last_failure.json`, optional e-mail (`GC_ALERT_EMAIL`), `max_active_runs=1`,
`catchup=False`, configurable schedule (`GC_SCHEDULE`, default manual), idempotent steps (dataset regeneration skipped when parameters match,
HDFS overwrite, full-refresh Spark writes, `CREATE ... IF NOT EXISTS`). Airflow submits Spark jobs; it does not process data.

```bash
python scripts/gcctl.py up bigdata orchestration       # Airflow at http://localhost:8080
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt   # generated admin password
```
Trigger the DAG from the UI with config such as `{"facilities": 20, "years": 2, "seed": 7}`. Standalone Airflow uses the sequential executor, so the two Gold branches run one after another.

## 14. Kafka integration (optional)

Topics `energy-readings`, `water-readings` (key = facility, so a facility's order is preserved per partition) and `weather-readings` (key = city), 3 partitions.
```bash
python scripts/gcctl.py up kafka
pip install -r requirements-kafka.txt
python scripts/gcctl.py kafka topics                         # idempotent creation
python scripts/gcctl.py kafka produce --limit 5000           # replay cleaned readings (synthetic; not live telemetry)
python scripts/gcctl.py kafka consume --group greencompute-energy   # run twice with the same group to see partitions split
python scripts/gcctl.py kafka describe | groups              # partitions, consumer groups, offsets
python scripts/gcctl.py kafka stream                         # Spark Structured Streaming (needs bigdata profile; downloads the Kafka connector)
```
The consumer commits offsets only after a batch was processed and persisted (at-least-once). The streaming spike rule is tested to flag the same hours as the batch detector; broker interaction is untested.

## 15. Dashboard

`python scripts/gcctl.py dashboard` (or `streamlit run app/Home.py`). Pages: **Overview, Regional overview, Energy, Water, Carbon, Anomalies, Scenario simulator.**
Sidebar filters (city, facility, date range) apply everywhere. A banner on every page states the data is simulated and a batch result, not a live feed.
Charts use a colour-blind-safe palette; empty selections, narrow ranges and missing data show explanatory states instead of errors.

**Screenshots: none are included.** The dashboard could not be rendered in the authoring environment (no Streamlit). The pages were executed against real data with a stub Streamlit, which catches data and code errors but not how it looks.
After your first run, add screenshots to `docs/screenshots/` and link them here.

## 16. Installation

Requirements: Python 3.10+ (3.11/3.12 recommended). Optional: Docker Desktop (WSL2 on Windows) for the `core/bigdata/orchestration/kafka` profiles; Java 11/17 only for local PySpark.

| Need | Install |
|---|---|
| Core + dashboard + tests | `pip install -r requirements-dev.txt` |
| Local PySpark | `pip install -r requirements-spark.txt` (Java required) |
| MySQL access | `pip install -r requirements-mysql.txt` |
| Kafka client | `pip install -r requirements-kafka.txt` |
| PyHive (Airflow image installs its own) | `pip install -r requirements-hive.txt` |

Windows: `scripts\windows\setup.ps1 [-WithSpark] [-WithMysql] [-WithKafka] [-WithHive]`. Linux/macOS: `bash scripts/linux/setup.sh [spark] [mysql] [kafka] [hive]`.
Check your machine any time: `python scripts/gcctl.py env-check`.

**Docker memory budget** (container limits; actual use is lower). Set Docker Desktop to at least the profile total.

| Profile | Services (limit) | Total |
|---|---|---|
| core | MySQL 0.75 GB, dashboard 0.5 GB | ~1.3 GB |
| bigdata | NameNode 0.75, DataNode 0.75, Spark master 2 (driver runs here), Spark worker 3, Hive 2 | ~8.5 GB |
| orchestration | Airflow 2 | 2 GB |
| kafka | Kafka 0.75 | ~0.75 GB |

Low-memory laptop (8 GB host): set `SPARK_WORKER_CORES=1`, `SPARK_WORKER_MEMORY=1g`, `SPARK_WORKER_MEM_LIMIT=1536m` in `.env`, use small datasets, do not run Airflow and Kafka together with `bigdata`, and use `GC_ENABLE_HIVE=false` if Hive is too heavy.

## 17. Execution instructions

| Goal | Command |
|---|---|
| Generate data | `python scripts/gcctl.py generate --facilities 10 --years 2 --name dev` |
| Pandas pipeline | `python scripts/gcctl.py local-pipeline --run dev` |
| Quality checks only | `python -m pipeline.quality` |
| Dashboard | `python scripts/gcctl.py dashboard` |
| Start Docker profile | `python scripts/gcctl.py up core` / `bigdata` / `orchestration` / `kafka` (several allowed) |
| **Whole Big Data pipeline** | `python scripts/gcctl.py bigdata pipeline --run dev` (upload, Spark x4, Hive, export to `data/processed/gold`, quality checks) |
| Verify the Big Data stack | `python scripts/gcctl.py bigdata verify` (PASS/FAIL per service) |
| MySQL | set passwords in `.env`; `up core`; `python scripts/gcctl.py mysql load` then `mysql verify` |
| See what a command would do | add `--dry-run` before the sub-command |
| Stop | `python scripts/gcctl.py down` (add `--volumes` to delete HDFS/MySQL/Airflow data) |
| Benchmark | `python -m spark.benchmarks.benchmark_pandas_vs_spark --input data/synthetic/dev --engines pandas,spark` |
| Cooling model, scenarios | produced by the pipeline (`data/processed/dq/cooling_model.json`) and the dashboard |

PowerShell wrappers: `scripts\windows\{setup,verify,quickstart,bigdata}.ps1` (`bigdata.ps1 up|pipeline|verify|airflow|kafka|down|status`).
Bash wrappers: `scripts/linux/{setup,verify,quickstart,bigdata}.sh`.

**Recommended order on your machine** (to turn "written" into "verified"):
1. `python -m pytest` (core suite) and `python scripts/gcctl.py local-pipeline`
2. `pip install -r requirements-spark.txt` then `python -m pytest tests/test_spark_jobs.py` (Spark parity)
3. `up bigdata`, `bigdata pipeline`, `bigdata verify`
4. `up bigdata orchestration`, trigger `greencompute_bigdata_pipeline`
5. `up core` + `mysql load`; optionally `up kafka`

## 18. Testing instructions

```bash
python -m pytest -q                         # everything runnable on this machine
python -m pytest tests/test_cleaning.py     # one area
python -m pytest tests/test_spark_jobs.py   # Spark static rules always; parity tests if pyspark + Java are installed
```
Tests check correctness rather than "does it run": hand-computed metrics; exact recovery of injected faults; monthly = daily = Silver totals;
idempotent re-runs; CSV vs JSON equivalence; Hive queries cross-checked against pandas; constraint violations rejected; dashboard pages executed on real data.
Pandas-vs-Spark equality is tested in `tests/test_spark_jobs.py`. Spark parity, real Airflow/MySQL/Kafka/Docker/Streamlit are **not covered until you run them**.
Last recorded run: `docs/test_runs/sandbox_test_run.txt` (223 passed, 7 skipped; produced with the stand-in runner in `tools/sandbox_runner/`, not real pytest).

## 19. Benchmarking methodology and actual results

Method ([`docs/benchmarking.md`](docs/benchmarking.md)): the same raw input is processed by both engines (load, clean, aggregate, anomaly detection);
wall time per stage, Spark session start-up reported separately, peak resident memory of the process tree (psutil), output sizes, a correctness comparison of the
Gold daily tables (relative difference per metric), and hardware/software versions are recorded to `docs/benchmarks/*.json`. Nothing is hardcoded.
Spark has JVM and scheduling overhead, so on small data pandas is expected to be faster; Spark pays off when data no longer fits one machine's memory.

**Actual results so far: pandas only.** *(1 CPU core, 3.9 GB RAM, Python 3.12.3, pandas 3.0.6, numpy 2.5.4, CSV input.)*

| Dataset | Rows | Total | Peak memory |
|---|---:|---:|---:|
| 20 facilities x 1 year | 174,155 | 1.86 s | 284 MB |
| 20 facilities x 5 years (reference volume) | 871,128 | 8.97 s | 1,146 MB |

**There is no Spark measurement and therefore no Pandas-vs-Spark comparison yet.** The 21.9M-row dataset has not been generated or processed. Run the benchmark on your machine to produce them.

## 20. Limitations and future improvements

Limitations: see "Known risks" in [`PROJECT_STATUS.md`](PROJECT_STATUS.md): synthetic data only; Spark/Hive/Airflow/Kafka/MySQL/Docker/Streamlit/PowerShell unexecuted;
illustrative tariffs and emission factors; renewable electricity treated as zero-emission; upward-only anomaly detection evaluated on strong injected faults; dev-grade security settings; single software stack tested.

Future improvements: ingest real CEA/CERC/CEEW data via the connectors; run and tune Spark at 21.9M rows and record the benchmark; incremental (dynamic-partition) Spark loads; Hive on an external metastore with persistence; Airflow with LocalExecutor/Celery and
connections/variables instead of environment variables; deterministic tie-break for conflicting duplicate readings; ML-based anomaly detection as an extension to the statistical baseline; state-level emission factors; authentication for the dashboard and Hive; CI pipeline running the test suite; an S3/EMR deployment per `docs/aws_deployment.md`.

## Repository layout

```
app/                Streamlit dashboard (Home.py, pages/, components/, services/ = pure-pandas data layer)
analytics/          metrics.py, anomaly_detection.py, scenarios.py, cooling_model.py, cooling_analysis.py
pipeline/           pandas engine: bronze.py, cleaning.py, aggregation.py, quality.py, run_local.py, orchestration.py
ingestion/          generators/ (synthetic data), connectors/ (public data), kafka/, loaders/ (MySQL)
spark/              ingestion/, transformations/, analytics/, benchmarks/, streaming/, common/
hive/               ddl/ (generated), queries/ (q1-q9)
airflow/dags/       local and big-data DAGs
mysql/              schema.sql, seed.sql (generated)
hadoop/             hadoop.env, configuration/
docker/ + docker-compose.yml   images and profiles (core, bigdata, orchestration, kafka)
scripts/            gcctl.py (control), generate_ddl.py, generate_seed_sql.py, windows/, linux/
common/             config, schema (single source of truth), DQ rules, anomaly params, io, hdfs client
tests/  docs/  aws/  tools/sandbox_runner/  data/{synthetic,raw,processed,reference}
```
"# greencompute-india" 
