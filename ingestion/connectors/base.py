"""Connector framework for EXTERNAL / public datasets.

Rules enforced here (see docs/data_sources.md):
  * every ingested dataset carries provenance: source, URL, retrieval time, geography, units, methodology, licence;
  * a dataset is only ever labelled `verified` if it has a source URL and an as-of date;
  * if a source cannot be reached the connector raises SourceUnavailable - it NEVER substitutes invented data.
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

DATA_CLASSES = ("measured", "publicly_reported", "estimated", "simulated", "sample_placeholder")


class SourceUnavailable(RuntimeError):
    pass


class ProvenanceError(ValueError):
    pass


@dataclass
class SourceMeta:
    name: str
    publisher: str
    url: str
    geography: str
    units: str
    methodology: str
    licence: str = "see publisher"
    data_class: str = "publicly_reported"
    verified: bool = False
    as_of: str = ""
    retrieved_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds"))

    def validate(self) -> None:
        if self.data_class not in DATA_CLASSES:
            raise ProvenanceError(f"data_class must be one of {DATA_CLASSES}")
        if self.verified and (not self.url or not self.as_of or self.data_class in ("simulated", "estimated", "sample_placeholder")):
            raise ProvenanceError("a dataset can only be 'verified' if it has a source URL, an as-of date and a "
                                  "measured/publicly_reported classification")


class Connector(ABC):
    meta: SourceMeta
    required_columns: tuple = ()

    @abstractmethod
    def fetch(self) -> pd.DataFrame:
        """Return the dataset or raise SourceUnavailable. Never fabricate rows."""

    def validate_frame(self, df: pd.DataFrame) -> pd.DataFrame:
        missing = [c for c in self.required_columns if c not in df.columns]
        if missing:
            raise ProvenanceError(f"{self.meta.name}: missing required columns {missing}")
        return df

    def run(self) -> pd.DataFrame:
        self.meta.validate()
        return self.validate_frame(self.fetch())


def write_with_provenance(df: pd.DataFrame, meta: SourceMeta, out_dir: Path, stem: str) -> Path:
    """Write ``<stem>.csv`` plus ``<stem>.provenance.json`` next to it."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    meta.validate()
    path = out_dir / f"{stem}.csv"
    df.to_csv(path, index=False, encoding="utf-8")
    (out_dir / f"{stem}.provenance.json").write_text(json.dumps({**asdict(meta), "rows": len(df)}, indent=2), encoding="utf-8")
    return path
