"""Chunked writers so very large datasets never have to fit in memory."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from common.io import FORMAT_EXT, resolve_format


class ChunkedWriter:
    def __init__(self, path: Path, fmt: str):
        self.fmt = resolve_format(fmt)
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.rows = 0
        self._fh = None
        self._pq = None
        self._schema = None
        self._header_done = False
        if self.fmt in ("csv", "json"):
            self._fh = open(self.path, "w", encoding="utf-8", newline="\n")

    def write(self, df: pd.DataFrame) -> None:
        if df.empty:
            return
        if self.fmt == "csv":
            df.to_csv(self._fh, index=False, header=not self._header_done, lineterminator="\n")
            self._header_done = True
        elif self.fmt == "json":
            text = df.to_json(orient="records", lines=True)
            self._fh.write(text if text.endswith("\n") else text + "\n")
        else:
            import pyarrow as pa
            import pyarrow.parquet as pq

            table = pa.Table.from_pandas(df, preserve_index=False)
            if self._pq is None:
                self._schema = table.schema
                self._pq = pq.ParquetWriter(self.path, self._schema, compression="snappy")
            self._pq.write_table(table.cast(self._schema))
        self.rows += len(df)

    def close(self) -> None:
        if self._fh:
            self._fh.close()
        if self._pq:
            self._pq.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def file_name(stem: str, fmt: str, suffix: str = "") -> str:
    return f"{stem}{suffix}.{FORMAT_EXT[resolve_format(fmt)]}"
