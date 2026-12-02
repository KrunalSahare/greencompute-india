"""Data loading (cached) and global sidebar filters shared by every page.

Filter state lives in Streamlit widgets under ``gc_*`` keys; the resolved selection is published to
``st.session_state["gc_filters"]`` (a ``dd.Filters``) on every run, so each page and KPI reads one consistent selection.
Nothing derived from the filters is cached, so changing a filter can never show stale numbers: only the immutable
Gold tables are cached, keyed by the catalog file's modification time.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import streamlit as st

from app.services import dashboard_data as dd
from common import config

from . import theme as T
from . import ui

FILTER_KEY_PREFIXES = ("gc_cities", "gc_cooling", "gc_fac_", "gc_dates")


@st.cache_data(show_spinner="Loading Gold tables ...")
def _load(gold_dir: str, signature: str) -> dd.Data:
    return dd.load_data(Path(gold_dir))


def get_data() -> dd.Data | None:
    gold = Path(config.GOLD_DIR)
    try:
        return _load(str(gold), dd.gold_signature(gold))
    except dd.DataNotFound as exc:
        st.error("No processed data found yet.")
        st.code(str(exc), language="text")
        return None
    except Exception as exc:  # noqa: BLE001 - surface any read problem instead of a blank page
        st.error(f"Could not load the Gold tables: {exc}")
        return None


def _range_value(value, lo: date, hi: date) -> tuple[date, date]:
    if isinstance(value, (tuple, list)):
        if len(value) == 2:
            return value[0], value[1]
        if len(value) == 1:
            return value[0], hi
        return lo, hi
    return value, value


def reset_filters() -> None:
    """Button callback: dropping the widget keys returns every filter to its default (all selected, full range)."""
    for key in list(st.session_state.keys()):
        if str(key).startswith(FILTER_KEY_PREFIXES):
            del st.session_state[key]


def sidebar_filters(data: dd.Data) -> dd.Filters:
    tables = data.tables
    base = dd.default_filters(tables)
    all_cooling = dd.cooling_options(tables)
    all_facilities = dd.facility_options(tables, base.cities)
    with st.sidebar:
        st.divider()
        ui.sidebar_section("Filters")
        cities = st.multiselect("City", list(base.cities), default=list(base.cities), key="gc_cities")
        cooling = st.multiselect("Cooling system", all_cooling, default=all_cooling, key="gc_cooling",
                                 format_func=lambda k: T.COOLING_LABELS.get(k, k))
        options = dd.facility_options(tables, cities, cooling)
        # The key encodes the scope, so narrowing City/Cooling gives a fresh facility list with everything selected.
        facilities = st.multiselect("Facility", options, default=options, key="gc_fac_" + "|".join(cities) + "#" + "|".join(cooling))
        lo, hi = dd.date_bounds(tables["gold_daily_facility"])
        picked = st.date_input("Date range", value=(lo, hi), min_value=lo, max_value=hi, key="gc_dates")
        start, end = _range_value(picked, lo, hi)
        st.button("Reset filters", on_click=reset_filters, key="gc_reset")
        st.caption(f"{len(facilities)} of {len(all_facilities)} facilities selected")
        st.divider()
        ui.sidebar_section("Dataset")
        fresh = dd.data_freshness(data)
        ui.sidebar_status([
            ("Data", "Synthetic"),
            ("Engine", str(data.catalog.get("engine", "unknown")).title()),
            ("Updated", fresh[0] if fresh else "unknown"),
            ("Provenance", "Manifest found" if data.provenance else "Not found"),
        ])
    cooling_sel = None if set(cooling) == set(all_cooling) else tuple(cooling)
    return dd.Filters(tuple(cities), tuple(facilities), start, end, cooling_sel)


def require_data() -> tuple[dd.Data, dd.Filters]:
    """Used by every page: returns (data, filters) or stops with a helpful message."""
    data = st.session_state.get("gc_data")
    filters = st.session_state.get("gc_filters")
    if data is None:
        ui.inject_css()
        data = get_data()
        if data is None:
            st.stop()
        filters = dd.default_filters(data.tables)
    return data, filters
