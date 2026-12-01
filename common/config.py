"""Central configuration: filesystem layout, HDFS layout and environment variables.

All values can be overridden with environment variables (or a ``.env`` file at the
project root). Nothing sensitive has a default value.
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_dotenv(path: Path | None = None) -> None:
    """Load KEY=VALUE pairs from .env without overriding real environment variables."""
    path = path or PROJECT_ROOT / ".env"
    if not path.exists():
        return
    try:
        from dotenv import load_dotenv as _load  # type: ignore

        _load(path, override=False)
        return
    except ImportError:
        pass
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_dotenv()


def env(name: str, default: str | None = None) -> str | None:
    return os.environ.get(name, default)


def env_required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is required. Copy .env.example to .env and set it."
        )
    return value


# ------------------------------------------------------------------ local layout
DATA_DIR = Path(env("GC_DATA_DIR", str(PROJECT_ROOT / "data")))
SYNTHETIC_DIR = DATA_DIR / "synthetic"
RAW_DIR = DATA_DIR / "raw"  # local Bronze / landing zone
PROCESSED_DIR = DATA_DIR / "processed"
SILVER_DIR = PROCESSED_DIR / "silver"
GOLD_DIR = PROCESSED_DIR / "gold"
DQ_DIR = PROCESSED_DIR / "dq"
REFERENCE_DIR = DATA_DIR / "reference"
BENCHMARK_DIR = PROJECT_ROOT / "docs" / "benchmarks"

DEFAULT_RUN_NAME = "dev"

# ------------------------------------------------------------------ HDFS layout
HDFS_URI = env("HDFS_URI", "hdfs://namenode:8020")
WEBHDFS_URL = env("WEBHDFS_URL", "http://namenode:9870")
HDFS_USER = env("HDFS_USER", "hadoop")
HDFS_BASE = env("GC_HDFS_BASE", "/greencompute")
# Layer -> sub-path below HDFS_BASE (also reused below an s3a:// base for AWS)
LAYER_PATHS = {
    "raw": "raw",  # files exactly as ingested (CSV / JSONL / Parquet)
    "bronze": "processed/bronze",  # Parquet snapshot of raw, all-string + ingest metadata
    "silver": "processed/silver",  # validated, cleaned, enriched, partitioned year/month
    "gold": "analytical/gold",  # aggregates, metrics, anomalies
    "dq": "analytical/dq",  # data-quality reports
    "checkpoints": "checkpoints",  # Spark Structured Streaming
}

SPARK_MASTER_URL = env("SPARK_MASTER_URL", "spark://spark-master:7077")
HIVE_HOST = env("HIVE_HOST", "hive")
HIVE_PORT = int(env("HIVE_PORT", "10000") or 10000)
HIVE_DATABASE = env("HIVE_DATABASE", "greencompute")

KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

MYSQL_HOST = env("MYSQL_HOST", "localhost")
MYSQL_PORT = int(env("MYSQL_PORT", "3306") or 3306)
MYSQL_DATABASE = env("MYSQL_DATABASE", "greencompute_india")


def storage_base_uri() -> str:
    """Base URI for Spark jobs: hdfs://..., s3a://..., or file:///... (local mode)."""
    override = env("GC_BASE_URI")
    if override:
        return override.rstrip("/")
    return f"{HDFS_URI.rstrip('/')}{HDFS_BASE}"


def layer_uri(layer: str, dataset: str | None = None, base: str | None = None) -> str:
    """Full URI of a layer (and optional dataset) in the distributed store."""
    if layer not in LAYER_PATHS:
        raise KeyError(f"Unknown layer {layer!r}; expected one of {sorted(LAYER_PATHS)}")
    uri = f"{(base or storage_base_uri()).rstrip('/')}/{LAYER_PATHS[layer]}"
    return f"{uri}/{dataset}" if dataset else uri


def local_layer_dir(layer: str, data_dir: Path | None = None) -> Path:
    root = data_dir or DATA_DIR
    return {
        "raw": root / "raw",
        "silver": root / "processed" / "silver",
        "gold": root / "processed" / "gold",
        "dq": root / "processed" / "dq",
    }[layer]
