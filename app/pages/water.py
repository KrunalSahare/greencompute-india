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
ui.page_header("Water", "Water consumption and Water Usage Effectiveness (WUE = litres per IT kWh).")
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
cool = dd.by_dimension(daily, "cooling_type")
ui.metric_row([
    ("Water consumed", f"{k['water_litres'] / 1e6:,.1f} ML", "megalitres, simulated"),
    ("WUE", dd.fmt_num(k["wue"], 3), "L per IT kWh"),
    ("Per facility per day", f"{k['water_litres'] / max(k['facilities'], 1) / max(k['days'], 1) / 1000:,.1f} kL", "kilolitres"),
    ("Thirstiest technology", charts.T.COOLING_LABELS.get(cool.sort_values('wue').iloc[-1]['cooling_type'], '?'), "highest WUE in selection")])
st.markdown("")
by = st.checkbox("Split monthly water by cooling technology", value=True)
m = dd.monthly(daily, ["cooling_type"] if by else None)
st.subheader("Monthly water use")
st.plotly_chart(charts.water_trend(m, "cooling_type" if by else None))
c1, c2 = st.columns(2)
with c1:
    st.subheader("WUE by cooling technology")
    st.plotly_chart(charts.wue_by_cooling(cool))
with c2:
    st.subheader("Water source distribution")
    ws = dd.water_by_source(daily, t["dim_facilities"])
    st.plotly_chart(charts.water_source_fig(ws))
    st.caption("Source is a facility attribute in the synthetic metadata; a facility's water is attributed to its single source.")
st.subheader("Facility ranking by WUE")
fac = dd.facility_summary(daily, t["dim_facilities"]).sort_values("wue", ascending=False)
st.plotly_chart(charts.facility_bars(fac, "wue", "WUE, L per IT kWh", charts.T.WATER_COLOR))
ui.note("Water figures come from a simulation where consumption depends mainly on cooling technology and ambient temperature. "
        "They illustrate relative differences, not real water footprints.")
