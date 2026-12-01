"""Water intelligence: consumption, WUE, trends, source distribution, cooling technology comparison."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Water", "Water consumption and Water Usage Effectiveness (WUE = litres per IT kWh).", ui.scope_meta(f))
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
cool = dd.by_dimension(daily, "cooling_type")
thirstiest = charts.T.COOLING_LABELS.get(cool.sort_values("wue").iloc[-1]["cooling_type"], "?")
ui.kpi_row([
    dict(label="Water consumed", value=f"{k['water_litres'] / 1e6:,.1f}", unit="ML", sub="Megalitres, simulated"),
    dict(label="WUE", value=dd.fmt_num(k["wue"], 3), unit="L/kWh", sub="Litres per IT kWh"),
    dict(label="Per facility per day", value=f"{k['water_litres'] / max(k['facilities'], 1) / max(k['days'], 1) / 1000:,.1f}", unit="kL", sub="Kilolitres"),
    dict(label="Highest-WUE technology", value=thirstiest, sub="In the current selection"),
], per_row=4)

ui.section_header("Trend", "Monthly consumption, optionally split by cooling technology.")
by = st.checkbox("Split monthly water by cooling technology", value=True)
m = dd.monthly(daily, ["cooling_type"] if by else None)
ui.chart(charts.water_trend(m, "cooling_type" if by else None), "Monthly water use and WUE", "Bars: megalitres. Line: litres per IT kWh.")

ui.section_header("Cooling and efficiency", "Cooling technology is the main driver of water intensity in this simulation.")
c1, c2 = st.columns(2, gap="large")
with c1:
    ui.chart(charts.wue_by_cooling(cool), "WUE by cooling technology", "Lower is more water-efficient.")
with c2:
    ws = dd.water_by_source(daily, t["dim_facilities"])
    ui.chart(charts.water_source_fig(ws), "Water source distribution", "A facility's water is attributed to its single source (synthetic metadata).")
ui.chart_header("Cooling technology comparison")
tech = cool.assign(technology=cool["cooling_type"].map(charts.T.COOLING_LABELS).fillna(cool["cooling_type"]), water_ml=cool["water_litres"] / 1e6,
                   energy_gwh=cool["total_kwh"] / 1e6)
ui.show_df(tech[["technology", "water_ml", "wue", "energy_gwh", "pue"]].rename(
    columns={"technology": "Technology", "water_ml": "Water (ML)", "wue": "WUE (L/kWh)", "energy_gwh": "Energy (GWh)", "pue": "PUE"}).round(3))

ui.section_header("Facilities", "Ranked by WUE.")
fac = dd.facility_summary(daily, t["dim_facilities"]).sort_values("wue", ascending=False)
ui.chart(charts.facility_bars(fac, "wue", "WUE, L per IT kWh", charts.T.WATER_COLOR), "Facility ranking by WUE")
ui.note("Water figures come from a simulation where consumption depends mainly on cooling technology and ambient temperature. "
        "They illustrate relative differences, not real water footprints.")
