import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pandas as pd
import pytest

from ingestion.connectors.base import ProvenanceError, SourceMeta, write_with_provenance
from ingestion.connectors.public_data import (CANDIDATE_SOURCES, HttpCsvConnector, LocalCsvConnector,
                                              ingest_verified_capacity, main)
from app.services import dashboard_data as dd
from tests.helpers import ROOT

CSV = "geography,installed_capacity_mw,source,source_url,as_of\nRegion A,100,Test Publisher,https://example.org/d,2025-03-31\n"


def meta(**kw):
    base = dict(name="cap", publisher="Test Publisher", url="https://example.org/d", geography="Region A", units="MW",
                methodology="as published", verified=True, as_of="2025-03-31")
    return SourceMeta(**{**base, **kw})


class _H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        body = CSV.encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def test_unreachable_source_raises_and_creates_no_data(tmp_path):
    c = HttpCsvConnector(meta(), "http://127.0.0.1:1/x.csv", timeout=1)
    with pytest.raises(Exception, match="No substitute data was created"):
        c.run()
    assert main(["from-url", "--name", "x", "--publisher", "p", "--source-url", "u", "--geography", "g", "--units", "u",
                 "--methodology", "m", "--url", "http://127.0.0.1:1/x.csv", "--out-dir", str(tmp_path)]) == 2
    assert not list(tmp_path.iterdir())


def test_http_fetch_works_against_a_real_local_server():
    srv = HTTPServer(("127.0.0.1", 0), _H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        df = HttpCsvConnector(meta(), f"http://127.0.0.1:{srv.server_port}/d.csv").run()
        assert df.loc[0, "installed_capacity_mw"] == 100
    finally:
        srv.shutdown()


def test_verified_ingest_writes_data_and_provenance_sidecar_and_dashboard_accepts_it():
    src = ROOT / "cap.csv"
    src.write_text(CSV, encoding="utf-8")
    ref = ROOT / "ref_ok"
    path = ingest_verified_capacity(LocalCsvConnector(meta(), src), ref)
    prov = json.loads((ref / "verified_capacity.provenance.json").read_text(encoding="utf-8"))
    assert path.exists() and prov["url"] == "https://example.org/d" and prov["verified"] is True and prov["rows"] == 1
    assert len(dd.verified_capacity(ref)) == 1


@pytest.mark.parametrize("bad_meta", [dict(verified=False), dict(as_of=""), dict(url=""), dict(data_class="estimated"),
                                      dict(data_class="sample_placeholder"), dict(data_class="simulated")])
def test_verification_requires_url_asof_and_a_real_classification(bad_meta):
    src = ROOT / "cap2.csv"
    src.write_text(CSV, encoding="utf-8")
    with pytest.raises(ProvenanceError):
        ingest_verified_capacity(LocalCsvConnector(meta(**bad_meta), src), ROOT / "ref_bad")
    assert not (ROOT / "ref_bad" / "verified_capacity.csv").exists()


@pytest.mark.parametrize("csv", [
    "geography,installed_capacity_mw,source,source_url,as_of\nA,,P,U,2025\n",              # blank capacity
    "geography,installed_capacity_mw,source,source_url,as_of\nA,-5,P,U,2025\n",            # negative
    "geography,installed_capacity_mw,source,source_url,as_of\nA,5,,U,2025\n",              # no source
    "geography,installed_capacity_mw,source,source_url,as_of\nA,5,P,,2025\n",              # no URL
    "geography,mw\nA,5\n"])                                                                # missing columns
def test_rows_without_numbers_or_sources_are_refused(csv):
    src = ROOT / "cap3.csv"
    src.write_text(csv, encoding="utf-8")
    with pytest.raises(ProvenanceError):
        ingest_verified_capacity(LocalCsvConnector(meta(), src), ROOT / "ref_bad2")


def test_the_shipped_sample_file_contains_no_capacity_numbers_and_is_never_treated_as_verified():
    from common import config
    sample = pd.read_csv(config.REFERENCE_DIR / "sample_public_capacity.csv")
    assert sample["installed_capacity_mw"].isna().all()
    assert sample["notes"].str.contains("NOT REAL DATA").all()
    assert dd.verified_capacity(config.REFERENCE_DIR) is None   # sample.csv is a different filename: dashboard ignores it


def test_candidate_registry_names_the_requested_publishers_and_claims_no_telemetry():
    pubs = " ".join(s["publisher"] for s in CANDIDATE_SOURCES)
    for name in ("CEEW", "Press Information Bureau", "CERC", "CPCB", "India Open Government Data", "IEA"):
        assert name in pubs or name.replace("CERC", "Central Electricity Regulatory") in pubs
    assert all(s["hourly_facility_telemetry_expected"] is False and "NOT VERIFIED" in s["status"] for s in CANDIDATE_SOURCES)


def test_write_with_provenance_rejects_invalid_metadata(tmp_path):
    with pytest.raises(ProvenanceError):
        write_with_provenance(pd.DataFrame({"a": [1]}), meta(data_class="bogus"), tmp_path, "x")
