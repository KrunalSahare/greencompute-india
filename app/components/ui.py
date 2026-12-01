"""Reusable UI building blocks shared by every page (Streamlit only; no data logic).

All dynamic text is HTML-escaped. HTML strings are kept on one line because Streamlit's markdown renderer treats
indented or blank-line-separated HTML as a code block.
"""
from __future__ import annotations

import contextlib
import html

import streamlit as st

from . import theme as T

e = html.escape

DATA_CLASS_TONE = {"simulated": "synthetic", "estimated": "warning", "publicly_reported": "success", "measured": "success",
                   "derived": "info", "sample_placeholder": "warning", "unknown": "neutral"}
DATA_CLASS_TEXT = {"simulated": "Synthetic", "estimated": "Estimated", "publicly_reported": "Public reference",
                   "measured": "Measured", "derived": "Derived", "sample_placeholder": "Placeholder", "unknown": "Unknown provenance"}


def inject_css() -> None:
    st.markdown(T.CSS, unsafe_allow_html=True)


# ---- small HTML fragments ---------------------------------------------------------------------------------------
def badge(data_class: str | None) -> str:
    """Coloured label for a data class: simulated / estimated / publicly_reported / measured / derived / unknown."""
    key = str(data_class or "unknown").lower()
    key = key if key in DATA_CLASS_TEXT else "unknown"
    accent, bg, fg = T.TONES[DATA_CLASS_TONE[key]]
    return f'<span class="gc-badge" style="background:{bg};color:{fg};border-color:{accent}55">{e(DATA_CLASS_TEXT[key])}</span>'


def chip(label: str, value: str = "", tone: str | None = None) -> str:
    dot = f'<span class="gc-dot" style="background:{T.TONES[tone][0]}"></span>' if tone in T.TONES else ""
    val = f"<b>{e(value)}</b>" if value else ""
    key = f'<span class="k">{e(label)}</span>' if label else ""
    return f'<span class="gc-chip">{dot}{key}{val}</span>'


def status_pill(text: str, tone: str = "success") -> None:
    st.markdown(chip("", text, tone), unsafe_allow_html=True)


# ---- headers ----------------------------------------------------------------------------------------------------
def page_header(title: str, subtitle: str = "", meta: list | None = None, eyebrow: str = "Resource intelligence · Mumbai region") -> None:
    """Page title block. ``meta`` is a list of (label, value[, tone]) tuples rendered as chips."""
    sub = f'<p class="gc-subtitle">{e(subtitle)}</p>' if subtitle else ""
    chips = "".join(chip(*m) for m in (meta or []))
    chips = f'<div class="gc-meta">{chips}</div>' if chips else ""
    st.markdown(f'<div class="gc-page-head"><div class="gc-eyebrow">{e(eyebrow)}</div>'
                f'<h1 class="gc-title">{e(title)}</h1>{sub}{chips}</div>', unsafe_allow_html=True)


def scope_meta(f, extra: list | None = None) -> list:
    """Header chips describing the active selection, so each page states what its numbers cover."""
    meta = [("Period", f"{f.start:%d %b %Y} – {f.end:%d %b %Y}"), ("Facilities", str(len(f.facilities))), ("Cities", ", ".join(f.cities) or "none")]
    if getattr(f, "cooling_types", None) is not None:
        meta.append(("Cooling", f"{len(f.cooling_types)} selected"))
    return meta + (extra or [])


def section_header(title: str, description: str = "") -> None:
    desc = f'<p class="gc-section-desc">{e(description)}</p>' if description else ""
    st.markdown(f'<div class="gc-section"><h2 class="gc-section-title">{e(title)}</h2>{desc}</div>', unsafe_allow_html=True)


def chart_header(title: str, description: str = "", data_class: str | None = None) -> None:
    """Title block placed above a chart so every chart reads the same way (title, what it shows, data class)."""
    tag = " " + badge(data_class) if data_class else ""
    desc = f'<p class="gc-chart-desc">{e(description)}</p>' if description else ""
    st.markdown(f'<div class="gc-chart-head"><p class="gc-chart-title">{e(title)}{tag}</p>{desc}</div>', unsafe_allow_html=True)


def chart(fig, title: str, description: str = "", data_class: str | None = "derived") -> None:
    """Chart container: header + Plotly figure (full width, mode bar kept for zoom/export)."""
    chart_header(title, description, data_class)
    st.plotly_chart(fig)


# ---- KPI cards --------------------------------------------------------------------------------------------------
def delta_text(pct: float | None, basis: str) -> str:
    """Neutral comparison line. ``None`` (no valid comparison window) renders nothing rather than an invented trend."""
    if pct is None:
        return ""
    arrow = "▲" if pct > 0 else "▼" if pct < 0 else "■"
    return f"{arrow} {pct:+.1f}% {basis}"


def kpi_card(label: str, value: str, unit: str = "", sub: str = "", delta: str = "") -> None:
    u = f'<span class="gc-kpi-unit">{e(unit)}</span>' if unit else ""
    s = f'<div class="gc-kpi-sub">{e(sub)}</div>' if sub else ""
    d = f'<div class="gc-kpi-delta">{e(delta)}</div>' if delta else ""
    st.markdown(f'<div class="gc-kpi"><div class="gc-kpi-label">{e(label)}</div>'
                f'<div class="gc-kpi-value">{e(value)}{u}</div>{s}{d}</div>', unsafe_allow_html=True)


def kpi_row(items: list[dict], per_row: int | None = None) -> None:
    """items: dicts with label, value and optional unit, sub, delta. Wraps into rows of ``per_row`` equal columns."""
    per_row = per_row or len(items)
    for start in range(0, len(items), per_row):
        chunk = items[start:start + per_row]
        for col, item in zip(st.columns(per_row, gap="medium"), chunk):
            with col:
                kpi_card(**item)


def metric_card(label: str, value: str, sub: str = "") -> None:
    kpi_card(label, value, sub=sub)


def metric_row(items: list[tuple]) -> None:
    """Compatibility wrapper: (label, value, sub) tuples as KPI cards in one row."""
    kpi_row([dict(label=i[0], value=i[1], sub=i[2] if len(i) > 2 else "") for i in items])


# ---- notices and states -----------------------------------------------------------------------------------------
def notice(kind: str, title: str = "", body: str = "", bullets: list[str] | None = None) -> None:
    """kind: info | synthetic | warning | critical | success | neutral."""
    accent, bg, fg = T.TONES.get(kind, T.TONES["info"])
    t = f'<div class="gc-notice-title">{e(title)}</div>' if title else ""
    b = e(body) if body else ""
    li = f'<ul>{"".join(f"<li>{e(x)}</li>" for x in bullets)}</ul>' if bullets else ""
    st.markdown(f'<div class="gc-notice" style="border-left-color:{accent};background:{bg};color:{fg}">{t}{b}{li}</div>',
                unsafe_allow_html=True)


def banner(text: str) -> None:
    notice("warning", body=text)


def note(text: str) -> None:
    notice("info", body=text)


def insight(text: str) -> None:
    st.markdown(f'<div class="gc-insight">{e(text)}</div>', unsafe_allow_html=True)


def empty_state(message: str = "No data for the current filters. Widen the date range or select more facilities.",
                title: str = "Nothing to show") -> None:
    st.markdown(f'<div class="gc-empty"><b>{e(title)}</b>{e(message)}</div>', unsafe_allow_html=True)


@contextlib.contextmanager
def loading(message: str = "Loading ..."):
    """Loading state for slow blocks: ``with ui.loading("Detecting ..."):``."""
    with st.spinner(message):
        yield


def pipeline_flow(stages: list[str]) -> None:
    parts = '<i>›</i>'.join(f"<span>{e(s)}</span>" for s in stages)
    st.markdown(f'<div class="gc-flow">{parts}</div>', unsafe_allow_html=True)


# ---- tables -----------------------------------------------------------------------------------------------------
def show_df(df, **kwargs) -> None:
    """st.dataframe at full width across Streamlit versions (the width API changed)."""
    for extra in ({"width": "stretch"}, {"use_container_width": True}, {}):
        try:
            st.dataframe(df, hide_index=True, **extra, **kwargs)
            return
        except TypeError:
            continue


def severity_table(df) -> None:
    """Table with a severity column tinted by level; falls back to a plain table if styling is unavailable."""
    colours = {"critical": (T.RED, "#FFFFFF"), "high": (T.SEVERITY_COLORS["high"], "#FFFFFF"), "warning": (T.AMBER, "#FFFFFF")}

    def tint(v):
        c = colours.get(str(v))
        return f"background-color:{c[0]};color:{c[1]};font-weight:600" if c else ""

    try:
        styled = df.style.map(tint, subset=["severity"]) if hasattr(df.style, "map") else df.style.applymap(tint, subset=["severity"])
        show_df(styled)
    except Exception:  # noqa: BLE001 - styling is cosmetic; never lose the data
        show_df(df)


# ---- global banner ----------------------------------------------------------------------------------------------
def provenance_banner(catalog: dict) -> None:
    engine = catalog.get("engine", "unknown")
    ts = catalog.get("finished_at_utc")
    when = f" (processed {str(ts)[:19].replace('T', ' ')} UTC with the {engine} engine)" if ts else f" ({engine} engine)"
    notice("synthetic", "Synthetic data notice",
           "Facility-level readings in this project are SIMULATED, not measured, and do not belong to any real facility or operator. "
           "Tariffs and emission factors are illustrative assumptions. "
           f"This is a batch snapshot{when}, not a live feed.")


# ---- sidebar ----------------------------------------------------------------------------------------------------
def sidebar_section(title: str) -> None:
    st.markdown(f'<div class="gc-side-title">{e(title)}</div>', unsafe_allow_html=True)


def sidebar_status(rows: list[tuple[str, str]]) -> None:
    body = "".join(f'<div class="row"><span>{e(k)}</span><b>{e(v)}</b></div>' for k, v in rows)
    st.markdown(f'<div class="gc-side-status">{body}</div>', unsafe_allow_html=True)
