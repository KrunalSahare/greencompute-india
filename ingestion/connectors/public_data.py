"""Connectors for public datasets, a registry of candidate sources, and the verified-capacity ingest gate.

    python -m ingestion.connectors.public_data sources                       # list candidate public sources
    python -m ingestion.connectors.public_data from-url --url URL --name N ...  # fetch a CSV (fails loudly if unreachable)
    python -m ingestion.connectors.public_data from-file --path P ...         # ingest a CSV you downloaded manually
    python -m ingestion.connectors.public_data sample                        # show the documented sample/template

NOTHING here was fetched during development (the authoring environment had no network access). The registry lists
WHERE to look; it asserts nothing about what those sites currently publish. None of these publishers is expected to
provide hourly facility-level telemetry - that is why the operational data in this project is synthetic.
"""
from __future__ import annotations

import argparse
import io
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pandas as pd

from common import config
from common.logging_setup import configure_logging, get_logger
from .base import Connector, ProvenanceError, SourceMeta, SourceUnavailable, write_with_provenance

log = get_logger("connectors")

CANDIDATE_SOURCES = [
    {"publisher": "CEEW (Council on Energy, Environment and Water)", "url": "https://www.ceew.in",
     "may_contain": "Research reports and datasets on India's power sector, energy demand and data-centre / digital-infrastructure energy use.",
     "geography": "India", "typical_granularity": "annual / scenario studies"},
    {"publisher": "Press Information Bureau (Government of India)", "url": "https://pib.gov.in",
     "may_contain": "Official press releases with headline figures (policy announcements, capacity additions).",
     "geography": "India", "typical_granularity": "announcement-level figures"},
    {"publisher": "Central Electricity Regulatory Commission (CERC)", "url": "https://cercind.gov.in",
     "may_contain": "Central tariff orders and regulations; state tariffs are set by state commissions (e.g. MERC for Maharashtra).",
     "geography": "India / central", "typical_granularity": "tariff orders (periodic)"},
    {"publisher": "Central Electricity Authority (CEA)", "url": "https://cea.nic.in",
     "may_contain": "CO2 Baseline Database for the Indian power sector (grid emission factors) and generation statistics.",
     "geography": "India", "typical_granularity": "annual"},
    {"publisher": "Central Pollution Control Board (CPCB)", "url": "https://cpcb.nic.in",
     "may_contain": "Air-quality and environmental monitoring data.", "geography": "India", "typical_granularity": "hourly / daily (air quality)"},
    {"publisher": "India Open Government Data Platform", "url": "https://data.gov.in",
     "may_contain": "Open datasets from ministries and agencies, including energy and environment catalogues.",
     "geography": "India", "typical_granularity": "varies by dataset"},
    {"publisher": "International Energy Agency (IEA)", "url": "https://www.iea.org",
     "may_contain": "Data-centre and network electricity-demand analysis and country energy statistics (some data behind registration or licence).",
     "geography": "global / India", "typical_granularity": "annual"},
]
for _s in CANDIDATE_SOURCES:
    _s["status"] = "NOT VERIFIED - listed from general knowledge; offline when written"
    _s["hourly_facility_telemetry_expected"] = False


class HttpCsvConnector(Connector):
    """Fetch a CSV over HTTP(S). Any network or HTTP failure raises SourceUnavailable."""

    def __init__(self, meta: SourceMeta, url: str, required_columns: tuple = (), timeout: float = 30.0):
        self.meta, self.url, self.required_columns, self.timeout = meta, url, required_columns, timeout

    def fetch(self) -> pd.DataFrame:
        try:
            with urllib.request.urlopen(urllib.request.Request(self.url, headers={"User-Agent": "greencompute-india/1.0"}),
                                        timeout=self.timeout) as resp:
                body = resp.read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise SourceUnavailable(f"{self.meta.name}: cannot fetch {self.url} ({exc}). No substitute data was created. "
                                    "Download the file manually and use the 'from-file' command.") from exc
        return pd.read_csv(io.BytesIO(body))


class LocalCsvConnector(Connector):
    """Ingest a file you downloaded yourself (the practical route for portals that need a browser/login)."""

    def __init__(self, meta: SourceMeta, path: Path, required_columns: tuple = ()):
        self.meta, self.path, self.required_columns = meta, Path(path), required_columns

    def fetch(self) -> pd.DataFrame:
        if not self.path.exists():
            raise SourceUnavailable(f"{self.meta.name}: file not found: {self.path}")
        return pd.read_csv(self.path)


CAPACITY_COLUMNS = ("geography", "installed_capacity_mw", "source", "source_url", "as_of")


def ingest_verified_capacity(connector: Connector, reference_dir: Path | None = None) -> Path:
    """The ONLY path that creates data/reference/verified_capacity.csv (the file the dashboard treats as verified).

    Requires: connector metadata marked verified (URL + as-of + measured/publicly_reported), and every row to carry
    a numeric capacity, a source and a source URL.
    """
    meta = connector.meta
    if not meta.verified:
        raise ProvenanceError(f"{meta.name} is not marked verified; refusing to publish it as verified capacity")
    df = connector.run()
    missing = [c for c in CAPACITY_COLUMNS if c not in df.columns]
    if missing:
        raise ProvenanceError(f"capacity data lacks columns {missing}")
    cap = pd.to_numeric(df["installed_capacity_mw"], errors="coerce")
    if cap.isna().any() or (cap <= 0).any():
        raise ProvenanceError("every row needs a positive numeric installed_capacity_mw")
    for col in ("source", "source_url", "as_of"):
        if df[col].isna().any() or (df[col].astype(str).str.strip() == "").any():
            raise ProvenanceError(f"every row needs a non-empty {col}")
    out_dir = Path(reference_dir or config.REFERENCE_DIR)
    path = write_with_provenance(df[list(CAPACITY_COLUMNS) + [c for c in df.columns if c not in CAPACITY_COLUMNS]], meta, out_dir, "verified_capacity")
    log.info("verified capacity written: %s (%d rows)", path, len(df))
    return path


def _meta_from_args(a) -> SourceMeta:
    return SourceMeta(name=a.name, publisher=a.publisher, url=a.source_url, geography=a.geography, units=a.units,
                      methodology=a.methodology, licence=a.licence, data_class="publicly_reported", verified=a.verified, as_of=a.as_of)


def main(argv=None) -> int:
    configure_logging()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("sources")
    sub.add_parser("sample")
    for name in ("from-url", "from-file"):
        s = sub.add_parser(name)
        s.add_argument("--name", required=True)
        s.add_argument("--publisher", required=True)
        s.add_argument("--source-url", required=True, help="the dataset's canonical URL")
        s.add_argument("--geography", required=True)
        s.add_argument("--units", required=True)
        s.add_argument("--methodology", required=True)
        s.add_argument("--licence", default="see publisher")
        s.add_argument("--as-of", default="")
        s.add_argument("--verified", action="store_true", help="assert that you checked the data against the source")
        s.add_argument("--capacity", action="store_true", help="publish as verified installed capacity (dashboard)")
        s.add_argument("--out-dir", default=str(config.REFERENCE_DIR))
        if name == "from-url":
            s.add_argument("--url", required=True, help="direct CSV download URL")
        else:
            s.add_argument("--path", required=True)
    a = p.parse_args(argv)
    if a.cmd == "sources":
        for s in CANDIDATE_SOURCES:
            print(f"- {s['publisher']}\n    {s['url']}\n    may contain: {s['may_contain']}\n    status: {s['status']}")
        return 0
    if a.cmd == "sample":
        print((config.REFERENCE_DIR / "sample_public_capacity.csv").read_text(encoding="utf-8"))
        return 0
    meta = _meta_from_args(a)
    conn = HttpCsvConnector(meta, a.url) if a.cmd == "from-url" else LocalCsvConnector(meta, Path(a.path))
    try:
        if a.capacity:
            ingest_verified_capacity(conn, Path(a.out_dir))
        else:
            write_with_provenance(conn.run(), meta, Path(a.out_dir), a.name.lower().replace(" ", "_"))
    except (SourceUnavailable, ProvenanceError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
