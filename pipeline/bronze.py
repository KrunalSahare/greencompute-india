"""Bronze / landing layer: validate raw files, then land them immutably with a manifest.

Landing is idempotent: files whose sha256 already matches the manifest are left untouched.
"""
from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from common.io import _READABLE, parquet_available, read_file
from common.logging_setup import get_logger
from common.schema import RAW_DATASETS
from ingestion.generators.provenance import sha256_file

log = get_logger("bronze")


class RawValidationError(RuntimeError):
    pass


def dataset_files(root: Path, dataset: str) -> list[Path]:
    root = Path(root)
    if dataset == "energy_readings":
        d = root / "energy_readings"
        files = [p for p in sorted(d.glob("*")) if p.suffix.lower() in _READABLE] if d.is_dir() else []
    else:
        files = [p for p in sorted(root.glob(f"{dataset}.*")) if p.suffix.lower() in _READABLE]
    return files


def _header(path: Path) -> list[str]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return list(pd.read_csv(path, nrows=0, encoding="utf-8").columns)
    if suffix in (".jsonl", ".json"):
        with open(path, encoding="utf-8") as fh:
            first = fh.readline()
        return list(json.loads(first).keys()) if first.strip() else []
    if suffix == ".parquet":
        import pyarrow.parquet as pq

        return list(pq.ParquetFile(path).schema_arrow.names)
    raise ValueError(path)


def count_rows(path: Path) -> int:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with open(path, "rb") as fh:
            n = sum(block.count(b"\n") for block in iter(lambda: fh.read(1 << 22), b""))
        return max(n - 1, 0)
    if suffix in (".jsonl", ".json"):
        with open(path, "rb") as fh:
            return sum(1 for line in fh if line.strip())
    import pyarrow.parquet as pq

    return pq.ParquetFile(path).metadata.num_rows


def validate_raw(input_dir: Path) -> dict:
    """Check every required dataset exists, is non-empty and has the contracted columns."""
    report: dict = {"datasets": {}, "errors": []}
    for dataset, required in RAW_DATASETS.items():
        files = dataset_files(input_dir, dataset)
        entry = {"files": [f.name for f in files], "rows": 0, "missing_columns": []}
        if not files:
            report["errors"].append(f"{dataset}: no files found under {input_dir}")
        for f in files:
            if f.suffix.lower() == ".parquet" and not parquet_available():
                report["errors"].append(f"{f.name}: Parquet input requires pyarrow")
                continue
            try:
                cols = _header(f)
            except Exception as exc:  # malformed file: report it, do not crash validation
                report["errors"].append(f"{f.name}: cannot read header ({type(exc).__name__}: {str(exc)[:80]})")
                continue
            absent = [c for c in required if c not in cols]
            if absent:
                entry["missing_columns"] = sorted(set(entry["missing_columns"]) | set(absent))
                report["errors"].append(f"{f.name}: missing columns {absent}")
            entry["rows"] += count_rows(f)
        if files and entry["rows"] == 0:
            report["errors"].append(f"{dataset}: files contain no data rows")
        if len({f.suffix.lower() for f in files}) > 1:
            report["errors"].append(f"{dataset}: mixed file formats {sorted({f.suffix.lower() for f in files})}; "
                                    "remove the stale files (the generator clears them automatically)")
        report["datasets"][dataset] = entry
    report["ok"] = not report["errors"]
    return report


def assert_valid_raw(input_dir: Path) -> dict:
    report = validate_raw(input_dir)
    if not report["ok"]:
        raise RawValidationError("; ".join(report["errors"]))
    return report


def land_bronze(input_dir: Path, raw_run_dir: Path) -> dict:
    """Copy validated raw files into the landing zone and write ``_manifest.json``."""
    input_dir, raw_run_dir = Path(input_dir), Path(raw_run_dir)
    raw_run_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = raw_run_dir / "_manifest.json"
    previous = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {"files": {}}
    files: dict = {}
    counts = {"ingested": 0, "unchanged": 0}
    sources = [f for ds in RAW_DATASETS for f in dataset_files(input_dir, ds)]
    if (input_dir / "data_provenance.json").exists():
        sources.append(input_dir / "data_provenance.json")
    for src in sources:
        rel = src.relative_to(input_dir)
        dst = raw_run_dir / rel
        digest = sha256_file(src)
        old = previous["files"].get(str(rel).replace("\\", "/"))
        if dst.exists() and old and old["sha256"] == digest and sha256_file(dst) == digest:
            files[str(rel).replace("\\", "/")] = old
            counts["unchanged"] += 1
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        files[str(rel).replace("\\", "/")] = {
            "sha256": digest, "bytes": src.stat().st_size,
            "rows": count_rows(src) if src.suffix.lower() != ".json" or src.name != "data_provenance.json" else None,
            "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        counts["ingested"] += 1
    # prune landed files that are no longer part of the source, so a re-run can never process stale data
    keep = {raw_run_dir / rel for rel in files}
    pruned = []
    for f in sorted(raw_run_dir.rglob("*")):
        if f.is_file() and f != manifest_path and f not in keep:
            f.unlink()
            pruned.append(str(f.relative_to(raw_run_dir)).replace("\\", "/"))
    for d in sorted((p for p in raw_run_dir.rglob("*") if p.is_dir()), reverse=True):
        if not any(d.iterdir()):
            d.rmdir()
    manifest = {"source_dir": str(input_dir), "files": files}
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    log.info("bronze landing: %d ingested, %d unchanged, %d stale pruned -> %s", counts["ingested"], counts["unchanged"],
             len(pruned), raw_run_dir)
    return {**counts, "pruned": pruned, "manifest": str(manifest_path)}


def load_raw(raw_run_dir: Path) -> dict[str, pd.DataFrame]:
    """Load landed raw datasets as string-typed frames (values untouched)."""
    out: dict[str, pd.DataFrame] = {}
    for dataset in RAW_DATASETS:
        files = dataset_files(raw_run_dir, dataset)
        if not files:
            raise RawValidationError(f"{dataset} not found in landing zone {raw_run_dir}")
        frames = [read_file(f, raw=True) for f in files]
        out[dataset] = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
    return out
