"""Table I/O for CSV, JSON Lines and Parquet, with Hive-style partitioned datasets.

Partition columns are encoded in directory names (``year=2024/month=3``) and removed
from the data files - exactly what Spark's ``partitionBy`` does - so datasets written by
the pandas engine and by Spark have the same layout and are read by the same reader.
"""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Iterable

import pandas as pd

FORMAT_EXT = {"csv": "csv", "json": "jsonl", "parquet": "parquet"}
_READABLE = {".csv": "csv", ".jsonl": "json", ".json": "json", ".parquet": "parquet"}


class ParquetUnavailable(RuntimeError):
    pass


def parquet_available() -> bool:
    try:
        import pyarrow  # noqa: F401

        return True
    except ImportError:
        return False


def resolve_format(fmt: str | None) -> str:
    fmt = (fmt or "auto").lower()
    if fmt == "auto":
        return "parquet" if parquet_available() else "csv"
    if fmt == "jsonl":
        fmt = "json"
    if fmt not in FORMAT_EXT:
        raise ValueError(f"Unsupported format {fmt!r}; use csv, json, parquet or auto")
    if fmt == "parquet" and not parquet_available():
        raise ParquetUnavailable("Parquet output requires pyarrow: pip install pyarrow")
    return fmt


def write_file(df: pd.DataFrame, path: Path, fmt: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "csv":
        df.to_csv(path, index=False, encoding="utf-8")
    elif fmt == "json":
        text = df.to_json(orient="records", lines=True, date_format="iso")
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text if text.endswith("\n") or not text else text + "\n")
    elif fmt == "parquet":
        resolve_format("parquet")
        df.to_parquet(path, index=False)
    else:
        raise ValueError(fmt)
    return path


def read_file(path: Path, raw: bool = False) -> pd.DataFrame:
    """Read one file. ``raw=True`` keeps CSV values as strings and disables JSON type coercion."""
    fmt = _READABLE.get(path.suffix.lower())
    if fmt is None:
        raise ValueError(f"Unsupported file type: {path}")
    if fmt == "csv":
        if raw:
            return pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
        return pd.read_csv(path, low_memory=False, encoding="utf-8")
    if fmt == "json":
        if raw:
            return pd.read_json(path, lines=True, dtype=False, convert_dates=False, encoding="utf-8")
        return pd.read_json(path, lines=True, encoding="utf-8")
    resolve_format("parquet")
    return pd.read_parquet(path)


def _partition_dir(row_keys: tuple, cols: Iterable[str]) -> str:
    return "/".join(f"{c}={k}" for c, k in zip(cols, row_keys))


def write_dataset(df: pd.DataFrame, root: Path, fmt: str, partition_cols: Iterable[str] = (),
                  overwrite: bool = True) -> Path:
    """Write ``df`` as a (possibly partitioned) dataset directory. Idempotent when overwrite=True."""
    root = Path(root)
    partition_cols = list(partition_cols)
    if overwrite and root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
    ext = FORMAT_EXT[fmt]
    if not partition_cols or df.empty:
        write_file(df, root / f"part-00000.{ext}", fmt)
    else:
        for keys, part in df.groupby(partition_cols, sort=True):
            keys = keys if isinstance(keys, tuple) else (keys,)
            keys = tuple(int(k) if isinstance(k, (int,)) or str(k).lstrip("-").isdigit() else k for k in keys)
            target = root / _partition_dir(keys, partition_cols) / f"part-00000.{ext}"
            write_file(part.drop(columns=partition_cols), target, fmt)
    (root / "_SUCCESS").write_text("", encoding="utf-8")
    return root


def _parse_partitions(rel_parts: tuple) -> dict:
    out = {}
    for seg in rel_parts:
        if "=" in seg:
            k, _, v = seg.partition("=")
            out[k] = int(v) if v.lstrip("-").isdigit() else v
    return out


def list_data_files(root: Path) -> list[Path]:
    return sorted(
        p for p in Path(root).rglob("*")
        if p.is_file() and p.suffix.lower() in _READABLE and not p.name.startswith(("_", "."))
    )


def read_dataset(path: Path, columns: list[str] | None = None, raw: bool = False) -> pd.DataFrame:
    """Read a file or a partitioned dataset directory into one DataFrame."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(path)
    if path.is_file():
        df = read_file(path, raw=raw)
    else:
        frames = []
        for f in list_data_files(path):
            part = read_file(f, raw=raw)
            for k, v in _parse_partitions(f.relative_to(path).parts[:-1]).items():
                part[k] = v
            frames.append(part)
        if not frames:
            return pd.DataFrame()
        frames = [f for f in frames if len(f.columns)] or frames
        df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
    for ts_col in ("ts",):
        if ts_col in df.columns and not pd.api.types.is_datetime64_any_dtype(df[ts_col]):
            df[ts_col] = pd.to_datetime(df[ts_col], errors="coerce")
    return df[columns] if columns else df
