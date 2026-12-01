# Troubleshooting

Entries marked (*) concern components that have **not been run** in the authoring environment; they list likely causes, not confirmed ones.
First step for almost everything: `python scripts/gcctl.py env-check`.

## Setup and Python

| Symptom | Likely cause / fix |
|---|---|
| PowerShell: "running scripts is disabled" | Use `powershell -ExecutionPolicy Bypass -File scripts\windows\setup.ps1`, or `Set-ExecutionPolicy -Scope Process Bypass` in the current window |
| `setup.ps1`: "Python 3.10+ not found" | Install Python from python.org with "Add python.exe to PATH"; the Microsoft Store stub does not count. `py -3 --version` should work |
| `ModuleNotFoundError: pyarrow` / Parquet error | Install pyarrow (`pip install -r requirements.txt`) or use `--output-format csv` / `--format csv` (the default for generation) |
| `ModuleNotFoundError: streamlit` | `pip install -r requirements-dev.txt` inside the activated `.venv` |
| Tests behave differently on older pandas | Tested on pandas 3.0.6 only; the code targets pandas >= 2.1 but the pandas-2 path is unverified. Report failing tests |
| Garbled characters in the console | Logging reconfigures stdout to UTF-8; on legacy consoles run `chcp 65001` |
| `.sh` scripts fail with `\r` errors after cloning on Windows | `.gitattributes` forces LF for shell/SQL; re-clone, or `git add --renormalize .` |

## Data and pipeline

| Symptom | Cause / fix |
|---|---|
| Many rows rejected as `unknown_facility` | Old files from a previous run mixed in. Fixed in the generator (clears its outputs) and landing zone (prunes stale files); if you copied files manually, delete the stale `energy_readings_*.csv` |
| `RawValidationError: mixed file formats` | A dataset has both `.csv` and `.jsonl`/`.parquet` files; keep one format per dataset |
| `QualityCheckFailed: monthly totals reconcile...` | Gold tables came from different runs; re-run the pipeline for the whole input |
| Dashboard: "No processed data found yet" | Run `generate` then `local-pipeline` (or `bigdata pipeline`); the dashboard reads `data/processed/gold` (override with `GC_DATA_DIR`) |
| Dashboard shows old data | Gold's `_catalog.json` modification time is the cache key; re-run the pipeline, then press `R` in the browser |
| Generation of 21.9M rows is slow / uses lots of disk | Expected (minutes; Parquet recommended). Generate only when benchmarking |

## Docker, general (*)

| Symptom | Likely cause / fix |
|---|---|
| `docker: command not found` | Install Docker Desktop (WSL2 backend on Windows) and restart the terminal |
| Containers killed / "Exited (137)" | Out of memory. Raise Docker Desktop memory (at least 8 GB for `bigdata`), lower `SPARK_WORKER_MEMORY` / `SPARK_WORKER_MEM_LIMIT`, or stop other profiles |
| Port already allocated | Another program uses 3306 / 8080 / 8501 / 9870 / 10000. Stop it or change the host port in `docker-compose.yml` / `.env` (`MYSQL_PORT`, `APP_PORT`). Spark UI is on 8081 so Airflow can use 8080 |
| `image not found` / pull access denied | Image tags were chosen from memory (see PROJECT_STATUS). Check the tag on Docker Hub and edit `docker-compose.yml` or `docker/*/Dockerfile` |
| Core profile: "Set MYSQL_ROOT_PASSWORD ..." | Copy `.env.example` to `.env` and set both passwords. There are intentionally no defaults |
| Exported files owned by root / permission denied on Linux (`./data`) | Containers write as their own user. `sudo chown -R $USER data` or run `chmod -R a+rwX data` |
| Windows path problems in compose volumes | Run commands from the repository root; keep the repo on the WSL2 filesystem or a drive shared with Docker Desktop |

## HDFS (*)

| Symptom | Likely cause / fix |
|---|---|
| `hdfs dfs -mkdir`: "Name node is in safe mode" | Wait 30-60 s after start (`hdfs dfsadmin -safemode get`); the DataNode must register first |
| `dfsadmin -report` shows 0 live DataNodes | Check `docker compose logs datanode`; common cause is a stale volume from a different NameNode: `gcctl down --volumes` (deletes HDFS data) and start again |
| Upload fails: "could only be written to 0 of the 1 minReplication nodes" | DataNode not registered or no disk; same as above |
| `fsck` reports `UNDER_REPLICATED` | Expected only if `dfs.replication` > number of DataNodes; the project sets 1 |
| WebHDFS upload from the host fails (DataNode hostname not found) | The client must run inside the Docker network (Airflow container) or use `gcctl hdfs put` (runs `hdfs dfs` inside the NameNode container) |

## Spark (*)

| Symptom | Likely cause / fix |
|---|---|
| Python version mismatch between driver and worker | PySpark requires the same minor version. Images are aligned on 3.10; a local driver on 3.12 against the Docker cluster will fail, use `--master local[*]` locally or run inside the containers |
| Executors cannot reach the driver / hang at "Initial job has not accepted any resources" | Set `spark.driver.host` (`gcctl` and the DAG do); check the worker is registered at http://localhost:8081 and has enough free memory for `spark.executor.memory` |
| `OutOfMemoryError` / container killed | Reduce data, raise `SPARK_WORKER_MEMORY` **and** `SPARK_WORKER_MEM_LIMIT`, raise `spark.driver.memory`, or lower `spark.sql.shuffle.partitions` for small inputs |
| `AnalysisException: cannot resolve column` | Raw files lack a contracted column (validation lists them), or a stale Bronze/Silver from a different schema: delete `/greencompute/processed` and re-run |
| `java: command not found` (local PySpark) | Install JDK 11 or 17 and set `JAVA_HOME` |
| Parity tests skipped | Install `requirements-spark.txt` and Java |
| Many tiny files in `gold` | Expected for partitioned tables on small data (one file per partition); for large data tune `repartition` |

## Hive (*)

| Symptom | Likely cause / fix |
|---|---|
| `beeline`: connection refused | HiveServer2 takes 60-120 s to start; watch `docker compose logs hive` for "Started HiveServer2" |
| Auth error | The project uses `hive.server2.authentication=NOSASL`; the JDBC URL must end with `;auth=noSasl` (gcctl does this) |
| Table exists but returns no rows | Run `gcctl hive setup` again (it runs `MSCK REPAIR TABLE`); confirm `hdfs dfs -ls /greencompute/analytical/gold/gold_monthly_facility` shows `year=*/month=*` |
| Queries parse but fail to execute (engine / Tez / MapReduce errors) | `docker/hive/hive-site.xml` sets local-mode MapReduce; the image's default engine may differ. Check Hive logs and adjust `hive.execution.engine` per the image documentation |
| Tables vanish after recreating the container | Metadata is in embedded Derby (no volume). Run `gcctl hive setup`; data is untouched because tables are external |
| `Failed with exception ... Parquet ... INT96` / type mismatch | A column type differs between the table spec and the files. DDL and Spark output are both driven by `common/schema.py`; regenerate DDL with `scripts/generate_ddl.py` and re-run the Spark job |

## Airflow (*)

| Symptom | Likely cause / fix |
|---|---|
| Admin password | `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt` or look in `docker compose logs airflow` |
| DAG not listed | Import error: UI banner "DAG import errors", or `docker compose exec airflow airflow dags list-import-errors` |
| `spark_*` task fails with `spark-submit: not found` | `SPARK_HOME` must point at the pip-installed pyspark (set in `docker/airflow/Dockerfile`); rebuild with `--build` |
| Task fails at `hive_*` with PyHive import errors | PyHive needs `thrift`; installed by the image. Use `GC_ENABLE_HIVE=false` to skip the Hive branch |
| Failure details | `data/processed/dq/last_failure.json` plus the task log in the UI |
| Gold branches run one after the other | Standalone Airflow uses the sequential executor; expected |

## Kafka (*)

| Symptom | Likely cause / fix |
|---|---|
| Producer/consumer on the host cannot connect | Use the external listener `localhost:29092` (default `KAFKA_BOOTSTRAP_SERVERS`); containers use `kafka:9092` |
| `NoBrokersAvailable` | Broker still starting (`docker compose logs kafka`), or port 29092 blocked |
| Consumer re-reads everything | Offsets are committed after each processed batch; a new `--group` starts from `earliest`. See `gcctl kafka groups` |
| Spark streaming cannot find the `kafka` source | The connector is downloaded with `--packages` at submit time; the Spark container needs internet access |

## MySQL (*)

| Symptom | Likely cause / fix |
|---|---|
| Schema not applied | Init scripts run only on an empty volume: `gcctl down --volumes`, then `up core` |
| `Access denied` | `.env` passwords differ from the ones the volume was created with; recreate the volume |
| Loader: "MYSQL_PASSWORD is required" | Set it in `.env` (no default) |
| CHECK constraint violated while loading | Data violates a rule (e.g. `pue < 1`); the Gold quality checks should have caught it, so re-run them |

## Streamlit (*)

| Symptom | Likely cause / fix |
|---|---|
| Blank page | Check the terminal for a Python traceback; run `python scripts/gcctl.py env-check` |
| `st.navigation` / `st.Page` attribute errors | Streamlit older than 1.36; upgrade with `pip install -U streamlit` |
| Map is empty | Facilities lack coordinates (check `dim_facilities`) |

## Reporting problems

The most useful report includes: the exact command, `gcctl env-check` output, the last 50 lines of the failing container's logs, and which `PROJECT_STATUS.md` row it concerns.
