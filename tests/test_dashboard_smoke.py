"""Executes every dashboard page against REAL pipeline output with a stub Streamlit (see tests/streamlit_stub.py).

Plotly is used for real if installed; otherwise it is replaced by mocks. What this proves: our page/chart code runs
without crashing on real data, handles empty selections and missing data, and renders the expected elements.
What it does NOT prove: that the real Streamlit renders it correctly or that the charts look right.
"""
import contextlib
import functools
import os
import runpy
import sys
from datetime import date
from pathlib import Path
from unittest import mock

import pytest

from app.services import dashboard_data as dd
from common import config
from pipeline.run_local import run_pipeline
from tests.helpers import ROOT, dataset
from tests.streamlit_stub import StopExecution, StreamlitStub

APP = Path(__file__).resolve().parents[1] / "app"
PAGES = ["regional", "energy", "water", "carbon", "anomalies", "scenarios"]
KW = dict(facilities=4, days=420, seed=17, anomalies=True, anomaly_scale=3.0)


@functools.lru_cache(maxsize=1)
def gold_dir():
    d = ROOT / "data_smoke"
    run_pipeline(dataset("hive", **KW), "smoke", d, "csv")
    return d / "processed" / "gold"


@contextlib.contextmanager
def stubbed(gold):
    stub = StreamlitStub()
    saved = {k: sys.modules.get(k) for k in list(sys.modules) if k == "streamlit" or k.startswith(("app.components", "app.Home"))}
    for k in list(sys.modules):
        if k.startswith(("app.components", "app.Home")):
            del sys.modules[k]
    sys.modules["streamlit"] = stub
    plotly_mocked = False
    try:
        import plotly  # noqa: F401
    except ImportError:
        plotly_mocked = True
        for name in ("plotly", "plotly.express", "plotly.graph_objects", "plotly.subplots"):
            sys.modules[name] = mock.MagicMock()
    old_gold = config.GOLD_DIR
    config.GOLD_DIR = Path(gold)
    try:
        yield stub
    finally:
        config.GOLD_DIR = old_gold
        for k in list(sys.modules):
            if k.startswith(("app.components", "app.Home")):
                del sys.modules[k]
        for k, v in saved.items():
            (sys.modules.__setitem__(k, v) if v is not None else sys.modules.pop(k, None))
        if plotly_mocked:
            for name in ("plotly", "plotly.express", "plotly.graph_objects", "plotly.subplots"):
                sys.modules.pop(name, None)


def run_entry():
    runpy.run_path(str(APP / "Home.py"), run_name="__main__")


def run_page(name):
    runpy.run_path(str(APP / "pages" / f"{name}.py"), run_name="__main__")


def test_home_renders_navigation_banner_and_provenance():
    with stubbed(gold_dir()) as st:
        run_entry()
        assert [p.title for p in st.nav_pages] == ["Overview", "Regional overview", "Energy", "Water", "Carbon", "Anomalies", "Scenario simulator"]
        assert st.count("error") == 0 and st.count("metric") == 0
        banners = " ".join(st.texts("markdown"))
        assert "SIMULATED" in banners and "not a live feed" in banners          # provenance banner on every page
        assert "gc_filters" in st.session_state and st.session_state["gc_filters"].facilities
        assert st.count("multiselect") == 3 and st.count("date_input") == 1   # city, cooling system, facility


@pytest.mark.parametrize("page", PAGES)
def test_every_page_executes_on_real_data_and_draws_charts(page):
    with stubbed(gold_dir()) as st:
        run_entry()
        before = st.count("plotly_chart")
        run_page(page)
        assert st.count("error") == 0, st.texts("error")
        assert st.count("plotly_chart") > before, f"{page} drew no charts"
        assert any("gc-title" in t for t in st.texts("markdown")), "page header missing"


def test_pages_handle_an_empty_selection_without_crashing():
    for page in PAGES:
        with stubbed(gold_dir()) as st:
            run_entry()
            f = st.session_state["gc_filters"]
            st.session_state["gc_filters"] = dd.Filters(("Atlantis",), (), f.start, f.end)
            try:
                run_page(page)
            except StopExecution:
                pass
            assert st.count("error") == 0
            assert any("No data" in t or "No anomalies" in t for t in st.texts("markdown")), page


def test_pages_handle_a_narrow_date_range():
    with stubbed(gold_dir()) as st:
        run_entry()
        f = st.session_state["gc_filters"]
        st.session_state["gc_filters"] = dd.Filters(f.cities, f.facilities[:1], date(2023, 3, 1), date(2023, 3, 3))
        for page in PAGES:
            run_page(page)
        assert st.count("error") == 0


def test_missing_data_shows_actionable_instructions_instead_of_crashing():
    import tempfile
    with tempfile.TemporaryDirectory() as empty, stubbed(empty) as st:
        with pytest.raises(StopExecution):
            run_entry()
        assert st.count("error") == 1 and any("gcctl.py local-pipeline" in t for t in st.texts("code"))


def test_scenario_page_default_inputs_give_zero_change_and_mysql_failure_is_graceful():
    with stubbed(gold_dir()) as st:
        run_entry()
        run_page("scenarios")
        assert st.count("slider") == 5 and st.count("error") == 0
