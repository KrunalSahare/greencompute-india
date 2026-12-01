"""Data loading (cached) and global sidebar filters shared by every page."""
from __future__ import annotations

from datetime import date
from pathlib import Path

import streamlit as st

from app.services import dashboard_data as dd
from common import config

from . import ui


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


def sidebar_filters(data: dd.Data) -> dd.Filters:
    tables = data.tables
    base = dd.default_filters(tables)
    with st.sidebar:
        st.markdown("### Filters")
        cities = st.multiselect("City", list(base.cities), default=list(base.cities))
        options = dd.facility_options(tables, cities)
        facilities = st.multiselect("Facility", options, default=options, key="fac_" + "|".join(cities))
        lo, hi = dd.date_bounds(tables["gold_daily_facility"])
        picked = st.date_input("Date range", value=(lo, hi), min_value=lo, max_value=hi)
        start, end = _range_value(picked, lo, hi)
        st.caption(f"{len(facilities)} of {len(dd.facility_options(tables, base.cities))} facilities selected")
        st.caption(f"Data: {config.GOLD_DIR}")
    return dd.Filters(tuple(cities), tuple(facilities), start, end)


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
