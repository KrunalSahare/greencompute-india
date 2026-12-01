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
ui.page_header("Regional overview", "Facilities, consumption and efficiency by city for the selected scope.", ui.scope_meta(f))
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()

k = dd.kpis(daily)
fac = dd.facility_summary(daily, t["dim_facilities"])
ui.kpi_row([
    dict(label="Facilities", value=f"{k['facilities']}", sub="Simulated facility profiles"),
    dict(label="Cities", value=f"{daily['city'].nunique()}", sub=", ".join(sorted(daily["city"].unique()))),
    dict(label="Simulated IT capacity", value=f"{fac['it_capacity_kw'].sum() / 1000:,.1f}", unit="MW", sub="Model input, not a measurement"),
    dict(label="Electricity consumed", value=dd.fmt_energy(k["total_kwh"]), sub=f"{k['days']} days in selection"),
    dict(label="PUE", value=dd.fmt_num(k["pue"], 3), sub="Total ÷ IT energy"),
    dict(label="Net emissions", value=f"{k['co2e_kg'] / 1000:,.0f}", unit="tCO2e", sub="Illustrative factors"),
], per_row=3)

verified = dd.verified_capacity()
if verified is None:
    ui.notice("neutral", "Installed capacity (verified): not available",
              "No sourced public dataset has been ingested yet, so no real-world capacity figure is shown. "
              "See docs/data_sources.md for candidate sources and the connector that ingests them.")
else:
    ui.section_header("Verified installed capacity", "Ingested public data with source and date.")
    ui.show_df(verified)

city = dd.by_dimension(daily, "city")
city["total_gwh"] = city["total_kwh"] / 1e6
ui.section_header("Cities", "Consumption and efficiency by city.")
c1, c2 = st.columns(2, gap="large")
with c1:
    ui.chart(charts.city_bars(city[["city", "total_gwh"]], "total_gwh", "GWh"), "Electricity by city", "Total facility energy over the period.")
with c2:
    ui.chart(charts.city_bars(city[["city", "pue"]], "pue", "PUE", color=charts.T.COOLING_COLOR, fmt=".3f"), "PUE by city", "Energy-weighted across the city's facilities.")
ui.chart_header("Environmental performance by city", "Ratios are recomputed from summed energy, water and emissions.", "derived")
perf = city.assign(water_ml=city["water_litres"] / 1e6, tco2e=city["co2e_kg"] / 1000)[
    ["city", "total_gwh", "pue", "wue", "cue", "renewable_share_pct", "water_ml", "tco2e"]]
ui.show_df(perf.rename(columns={"city": "City", "total_gwh": "Energy (GWh)", "pue": "PUE", "wue": "WUE (L/kWh)", "cue": "CUE (kgCO2e/kWh)",
                                "renewable_share_pct": "Renewable (%)", "water_ml": "Water (ML)", "tco2e": "Net CO2e (t)"}).round(3))

ui.section_header("Facilities", "Location, size and performance of each facility (synthetic).")
ui.chart(charts.facility_map(fac), "Facility map", "Bubble size = total energy, colour = PUE. Locations are simulated.", "simulated")
show = fac[["facility_id", "city", "cooling_type", "it_capacity_kw", "total_kwh", "pue", "wue", "cue", "renewable_share_pct"]].copy()
show["total_gwh"] = show.pop("total_kwh") / 1e6
show["cooling_type"] = show["cooling_type"].map(charts.T.COOLING_LABELS).fillna(show["cooling_type"])
ui.show_df(show.rename(columns={"facility_id": "Facility", "city": "City", "cooling_type": "Cooling", "it_capacity_kw": "IT capacity (kW, simulated)",
                                "total_gwh": "Electricity (GWh)", "pue": "PUE", "wue": "WUE (L/kWh)", "cue": "CUE (kgCO2e/kWh)",
                                "renewable_share_pct": "Renewable (%)"}).round(3))
with st.expander("Data provenance of everything on this page"):
    ui.show_df(dd.provenance_table(data))
