"""Regional overview: facilities, consumption and efficiency by city."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Regional overview", "Facilities, consumption and efficiency by city for the selected scope.")
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()

k = dd.kpis(daily)
fac = dd.facility_summary(daily, t["dim_facilities"])
ui.metric_row([
    ("Facilities", f"{k['facilities']}", "simulated"),
    ("Cities", f"{daily['city'].nunique()}", ", ".join(sorted(daily["city"].unique()))),
    ("Simulated IT capacity", f"{fac['it_capacity_kw'].sum() / 1000:,.1f} MW", "model input, not a measurement"),
    ("Electricity consumed", dd.fmt_energy(k["total_kwh"]), f"{k['days']} days in selection"),
    ("PUE", dd.fmt_num(k["pue"], 3), "total / IT energy")])
st.markdown("")

verified = dd.verified_capacity()
if verified is None:
    ui.note("Installed capacity (verified): not available. No sourced public dataset has been ingested yet, so no real-world "
            "capacity figure is shown. See docs/data_sources.md for candidate sources and the connector that ingests them.")
else:
    st.subheader("Verified installed capacity (ingested public data)")
    ui.show_df(verified)

city = dd.by_dimension(daily, "city")
city["total_gwh"] = city["total_kwh"] / 1e6
c1, c2 = st.columns(2)
with c1:
    st.subheader("Electricity by city")
    st.plotly_chart(charts.city_bars(city[["city", "total_gwh"]], "total_gwh", "GWh"))
with c2:
    st.subheader("PUE by city")
    st.plotly_chart(charts.city_bars(city[["city", "pue"]], "pue", "PUE", color=charts.T.COOLING_COLOR, fmt=".3f"))

st.subheader("Facilities")
st.plotly_chart(charts.facility_map(fac))
show = fac[["facility_id", "city", "cooling_type", "it_capacity_kw", "total_kwh", "pue", "wue", "cue", "renewable_share_pct"]].copy()
show["total_gwh"] = show.pop("total_kwh") / 1e6
ui.show_df(show.rename(columns={"it_capacity_kw": "IT capacity (kW, simulated)", "total_gwh": "Electricity (GWh)",
                                "pue": "PUE", "wue": "WUE (L/kWh)", "cue": "CUE (kgCO2e/kWh)", "renewable_share_pct": "Renewable (%)"}).round(3))
with st.expander("Data provenance of everything on this page"):
    ui.show_df(dd.provenance_table(data))
