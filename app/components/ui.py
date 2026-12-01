"""Small UI helpers shared by all pages (Streamlit only; no data logic)."""
from __future__ import annotations

import html

import streamlit as st

from . import theme


def inject_css() -> None:
    st.markdown(theme.CSS, unsafe_allow_html=True)


def page_header(title: str, subtitle: str = "") -> None:
    subtitle_html = f'<p class="gc-sub">{html.escape(subtitle)}</p>' if subtitle else ""
    st.markdown(
        '<div class="gc-page-heading">'
        '<div class="gc-eyebrow"><span class="gc-eyebrow-dot"></span> RESOURCE INTELLIGENCE · MUMBAI REGION</div>'
        f'<h1>{html.escape(title)}</h1>{subtitle_html}</div>',
        unsafe_allow_html=True,
    )


def metric_card(label: str, value: str, sub: str = "") -> None:
    sub_html = f'<div class="sub">{html.escape(sub)}</div>' if sub else ""
    st.markdown(
        f'<div class="gc-card"><div class="label">{html.escape(label)}</div>'
        f'<div class="value">{html.escape(value)}</div>{sub_html}</div>',
        unsafe_allow_html=True,
    )


def metric_row(items: list[tuple]) -> None:
    """items: (label, value, sub) tuples laid out in equal columns."""
    cols = st.columns(len(items), gap="medium")
    for col, item in zip(cols, items):
        with col:
            metric_card(*item)


def banner(text: str) -> None:
    st.markdown(f'<div class="gc-banner">{html.escape(text)}</div>', unsafe_allow_html=True)


def note(text: str) -> None:
    st.markdown(f'<div class="gc-note">{html.escape(text)}</div>', unsafe_allow_html=True)


def empty_state(message: str = "No data for the current filters. Widen the date range or select more facilities.") -> None:
    st.markdown(f'<div class="gc-empty">{html.escape(message)}</div>', unsafe_allow_html=True)


def show_df(df, **kwargs) -> None:
    """st.dataframe at full width across Streamlit versions (the width API changed)."""
    for extra in ({"width": "stretch"}, {"use_container_width": True}, {}):
        try:
            st.dataframe(df, hide_index=True, **extra, **kwargs)
            return
        except TypeError:
            continue


def provenance_banner(catalog: dict) -> None:
    engine = catalog.get("engine", "?")
    ts = str(catalog.get("finished_at_utc", "unknown time"))[:19].replace("T", " ")
    banner(
        "SYNTHETIC DATA NOTICE · Every operational reading shown here is SIMULATED, not measured, "
        "and does not belong to a real facility or operator. Tariffs and emission factors are illustrative assumptions. "
        f"This is a batch snapshot (processed {ts} UTC with the {engine} engine), not a live feed."
    )
