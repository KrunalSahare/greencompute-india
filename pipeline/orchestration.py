"""Task functions shared by the Airflow DAGs and scripts/gcctl.py (so they are unit-testable without Airflow)."""
from __future__ import annotations

import json
import re
from pathlib import Path

from common import config
from common.hdfs import WebHDFS
from common.io import list_data_files
from common.logging_setup import get_logger
from common.schema import RAW_DATASETS
from pipeline.bronze import assert_valid_raw, dataset_files

log = get_logger("orchestration")


# ------------------------------------------------------------------------------ HDFS
def hdfs_dirs(base: str = config.HDFS_BASE) -> list[str]:
    return [f"{base}/{p}" for p in config.LAYER_PATHS.values()] + [f"{base}/analytical/gold/_export"]


def raw_upload_plan(input_dir: Path, base: str = config.HDFS_BASE) -> list[tuple[Path, str]]:
    """(local file, hdfs path) pairs using the layout the Spark jobs read: raw/<dataset>/<file>."""
    plan = []
    for ds in RAW_DATASETS:
        for f in dataset_files(Path(input_dir), ds):
            plan.append((f, f"{base}/{config.LAYER_PATHS['raw']}/{ds}/{f.name}"))
    return plan


def hdfs_init(client: WebHDFS, base: str = config.HDFS_BASE) -> list[str]:
    done = []
    for d in hdfs_dirs(base):
        if not client.mkdirs(d):
            raise RuntimeError(f"mkdirs failed for {d}")
        done.append(d)
    return done


def hdfs_upload(client: WebHDFS, input_dir: Path, base: str = config.HDFS_BASE) -> dict:
    """Idempotent upload (overwrite) followed by size verification against the local files."""
    assert_valid_raw(Path(input_dir))
    hdfs_init(client, base)
    uploaded, total = [], 0
    for local, remote in raw_upload_plan(input_dir, base):
        client.mkdirs(remote.rsplit("/", 1)[0])
        size = client.put_file(local, remote, overwrite=True)
        remote_size = int(client.status(remote)["length"])
        if remote_size != local.stat().st_size or size != remote_size:
            raise RuntimeError(f"size mismatch after upload of {local.name}: local={local.stat().st_size} hdfs={remote_size}")
        uploaded.append(remote)
        total += size
    log.info("uploaded %d files (%d bytes) to HDFS and verified sizes", len(uploaded), total)
    return {"files": uploaded, "bytes": total}


def hdfs_export_gold(
    client: WebHDFS,
    local_gold_dir: Path,
    base: str = config.HDFS_BASE
) -> dict:
    """
    Copy Gold Parquet from HDFS to the local dashboard folder.

    Removes previous copies of each dataset before exporting,
    preventing stale Parquet files from being read alongside
    the latest Spark output.
    """
    import shutil

    root = f"{base}/{config.LAYER_PATHS['gold']}"
    local_gold_dir = Path(local_gold_dir)
    local_gold_dir.mkdir(parents=True, exist_ok=True)

    n = total = 0
    refreshed_datasets = set()

    for remote, size in client.list_files(root):
        name = remote.rsplit("/", 1)[-1]

        if name.startswith(("_", ".")) or "/_export" in remote:
            continue

        relative = remote[len(root):].lstrip("/")
        if not relative:
            continue

        # The first path component is the Gold dataset name.
        dataset_name = relative.split("/", 1)[0]

        # Clean each dataset only once during this export.
        if dataset_name not in refreshed_datasets:
            dataset_dir = local_gold_dir / dataset_name

            if dataset_dir.is_dir():
                shutil.rmtree(dataset_dir)
            elif dataset_dir.exists():
                dataset_dir.unlink()

            refreshed_datasets.add(dataset_name)

        destination = local_gold_dir / relative
        destination.parent.mkdir(parents=True, exist_ok=True)

        client.get_file(remote, destination)

        n += 1
        total += size

    catalog = {
        "engine": "spark",
        "exported_from": root,
        "files": n
    }

    (local_gold_dir / "_catalog.json").write_text(
        json.dumps(catalog, indent=2),
        encoding="utf-8"
    )

    log.info(
        "exported %d gold files (%d bytes) from %s",
        n, total, root
    )

    return {"files": n, "bytes": total}

# ------------------------------------------------------------------------------ Spark
JOBS = {
    "bronze": "spark/ingestion/bronze_ingest.py",
    "silver": "spark/transformations/silver_clean.py",
    "gold": "spark/transformations/gold_aggregate.py",
    "anomalies": "spark/analytics/anomaly_detection.py",
}


def spark_submit_command(job: str, project_dir: str = "/opt/greencompute", master: str | None = None,
                         spark_submit: str = "spark-submit", base_uri: str | None = None, extra: list[str] | None = None,
                         conf: list[str] | None = None) -> list[str]:
    """spark-submit options (--master, --conf ...) come first; application arguments (--base-uri ...) after the script."""
    cmd = [spark_submit]
    if master:
        cmd += ["--master", master]
    cmd += list(conf or [])
    cmd += ["--name", f"greencompute-{job}", f"{project_dir}/{JOBS[job]}"]
    if base_uri:
        cmd += ["--base-uri", base_uri]
    return cmd + (extra or [])


# ------------------------------------------------------------------------------ Hive
def split_sql_statements(text: str) -> list[str]:
    """Split a HiveQL/SQL script into statements; drops -- comments; respects quoted strings."""
    cleaned = []
    for line in text.splitlines():
        out, quote = [], None
        i = 0
        while i < len(line):
            ch = line[i]
            if quote:
                out.append(ch)
                if ch == quote:
                    quote = None
            elif ch in ("'", '"', "`"):
                quote = ch
                out.append(ch)
            elif ch == "-" and line[i:i + 2] == "--":
                break
            else:
                out.append(ch)
            i += 1
        cleaned.append("".join(out))
    statements, cur, quote = [], [], None
    for ch in "\n".join(cleaned):
        if quote:
            cur.append(ch)
            if ch == quote:
                quote = None
        elif ch in ("'", '"', "`"):
            quote = ch
            cur.append(ch)
        elif ch == ";":
            s = "".join(cur).strip()
            if s:
                statements.append(s)
            cur = []
        else:
            cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        statements.append(tail)
    return statements


def substitute_hivevars(sql: str, variables: dict[str, str]) -> str:
    def repl(m):
        key = m.group(1)
        if key not in variables:
            raise KeyError(f"hive variable {key!r} not provided (use --hivevar {key}=...)")
        return str(variables[key])

    return re.sub(r"\$\{hivevar:([A-Za-z0-9_]+)\}", repl, sql)


def hive_execute_file(path: Path, variables: dict[str, str] | None = None, host: str = config.HIVE_HOST,
                      port: int = config.HIVE_PORT, fetch: bool = False) -> list[list[tuple]]:
    """Run a script through HiveServer2 using PyHive (NOSASL). Returns result sets when fetch=True."""
    try:
        from pyhive import hive  # type: ignore
    except ImportError as e:
        raise RuntimeError("PyHive is required for Hive access: pip install -r requirements-hive.txt") from e
    results = []
    conn = hive.Connection(host=host, port=port, auth="NOSASL", database="default")
    try:
        cur = conn.cursor()
        for stmt in split_sql_statements(Path(path).read_text(encoding="utf-8")):
            cur.execute(substitute_hivevars(stmt, variables or {}))
            if fetch and cur.description:
                results.append(cur.fetchall())
    finally:
        conn.close()
    return results


# ------------------------------------------------------------------------------ dataset + notifications
DEFAULT_PARAMS = {"run_name": "airflow", "facilities": 10, "years": 2, "start_date": "2023-01-01", "seed": 42, "format": "csv"}


def ensure_dataset(params: dict, synthetic_dir: Path | None = None) -> Path:
    """Generate the synthetic dataset unless an identical one (same parameters) already exists -> idempotent."""
    from ingestion.generators.generate import GenConfig, generate_dataset

    p = {**DEFAULT_PARAMS, **(params or {})}
    out = Path(synthetic_dir or config.SYNTHETIC_DIR) / str(p["run_name"])
    wanted = {"facilities": int(p["facilities"]), "years": int(p["years"]), "start_date": str(p["start_date"]),
              "seed": int(p["seed"]), "resolved_format": p["format"]}
    prov = out / "data_provenance.json"
    if prov.exists():
        have = json.loads(prov.read_text(encoding="utf-8")).get("config", {})
        if all(have.get(k) == v for k, v in wanted.items()):
            log.info("dataset %s already generated with identical parameters; skipping", out)
            return out
        log.info("dataset %s exists with different parameters; regenerating", out)
    generate_dataset(GenConfig(facilities=wanted["facilities"], years=wanted["years"], start_date=wanted["start_date"],
                               seed=wanted["seed"], output_format=p["format"]), out)
    return out


def write_failure_record(context: dict, dq_dir: Path | None = None) -> Path:
    """Airflow on_failure_callback: leaves a clear, machine-readable failure status next to the DQ reports."""
    from datetime import datetime, timezone

    dq_dir = Path(dq_dir or config.DQ_DIR)
    dq_dir.mkdir(parents=True, exist_ok=True)
    ti = context.get("task_instance")
    record = {"status": "FAILED", "dag_id": getattr(ti, "dag_id", context.get("dag_id")),
              "task_id": getattr(ti, "task_id", context.get("task_id")),
              "run_id": context.get("run_id"), "exception": str(context.get("exception")),
              "at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    path = dq_dir / "last_failure.json"
    path.write_text(json.dumps(record, indent=2), encoding="utf-8")
    log.error("PIPELINE FAILURE: %s", record)
    return path


def spark_conf_args(master_driver_host: str = "$(hostname)") -> list[str]:
    """Defaults sized for a laptop (see docs/troubleshooting.md). Driver host lets executors call back."""
    return ["--conf", f"spark.driver.host={master_driver_host}", "--conf", "spark.driver.bindAddress=0.0.0.0",
            "--conf", "spark.driver.memory=1g", "--conf", "spark.executor.memory=1g", "--conf", "spark.executor.cores=1",
            "--conf", "spark.sql.shuffle.partitions=8"]


def check_silver_stats(client: WebHDFS, base: str = config.HDFS_BASE, max_reject_ratio: float = 0.05) -> dict:
    """Quality gate after the Silver job: reads the stats JSON the job wrote to HDFS."""
    root = f"{base}/{config.LAYER_PATHS['dq']}/silver_stats"
    files = [p for p, _ in client.list_files(root) if p.rsplit("/", 1)[-1].startswith("part-")]
    if not files:
        raise RuntimeError(f"no silver stats found under {root}")
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "stats.json"
        client.get_file(files[0], local)
        stats = json.loads(local.read_text(encoding="utf-8").strip().splitlines()[0])
    if stats["rows_out"] <= 0:
        raise RuntimeError("silver produced no rows")
    ratio = stats["rows_rejected"] / max(stats["rows_in"], 1)
    if ratio > max_reject_ratio:
        raise RuntimeError(f"reject ratio {ratio:.2%} exceeds limit {max_reject_ratio:.0%}")
    return stats
