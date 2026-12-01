"""Carbon intelligence: emissions, CUE, renewable share and the emission-factor assumptions."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Carbon", "Estimated CO2e emissions, Carbon Usage Effectiveness (CUE) and renewable electricity share.", ui.scope_meta(f))
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
avoided = (k["co2e_gross_kg"] - k["co2e_kg"]) / 1000
ui.kpi_row([
    dict(label="Net emissions", value=f"{k['co2e_kg'] / 1000:,.0f}", unit="tCO2e", sub="After renewable electricity"),
    dict(label="Location-based emissions", value=f"{k['co2e_gross_kg'] / 1000:,.0f}", unit="tCO2e", sub="All energy at the grid average"),
    dict(label="CUE", value=dd.fmt_num(k["cue"], 4), unit="kgCO2e/kWh", sub="Net emissions per IT kWh"),
    dict(label="Renewable share", value=dd.fmt_num(k["renewable_share_pct"], 1), unit="%", sub="Renewable ÷ total energy"),
    dict(label="Netted off by renewables", value=f"{avoided:,.0f}", unit="tCO2e", sub="Location-based minus net (accounting, not a measured saving)"),
    dict(label="Electricity cost", value=f"INR {k['cost_inr'] / 1e7:,.2f}", unit="crore", sub="Illustrative tariffs"),
], per_row=3)

m = dd.monthly(daily)
fac = dd.facility_summary(daily, t["dim_facilities"])
ui.section_header("Emissions over time", "Estimated from simulated energy and illustrative emission factors.")
ui.chart(charts.emissions_trend(m), "Emissions and renewable share by month", "Net emissions (bars) and renewable share of energy (line).", "estimated")
c1, c2 = st.columns(2, gap="large")
with c1:
    ui.chart(charts.cue_trend(m), "CUE trend", "Net emissions per IT kWh. Lower means less carbon per unit of useful compute energy.", "estimated")
with c2:
    city = dd.by_dimension(daily, "city")
    city["tco2e"] = city["co2e_kg"] / 1000
    ui.chart(charts.city_bars(city[["city", "tco2e"]], "tco2e", "tCO2e", charts.T.CARBON_COLOR, ",.0f"), "Emissions by city", "Regional comparison, net emissions.", "estimated")

ui.section_header("Facility level", "Which facilities emit most, and how much of their energy is renewable.")
c3, c4 = st.columns(2, gap="large")
with c3:
    ui.chart(charts.facility_bars(fac.assign(tco2e=fac["co2e_kg"] / 1000), "tco2e", "Net emissions, tCO2e", charts.T.CARBON_COLOR),
             "Net emissions by facility", "Total over the selected period.", "estimated")
with c4:
    ui.chart(charts.renewable_by_facility_fig(fac), "Renewable share by facility", "Renewable energy as a share of total energy.", "derived")

ui.section_header("Emission-factor assumptions")
ef = t["dim_emission_factors"]
ef = ef[ef["year"].isin(daily["year"].unique())]
ui.show_df(ef[["geography", "year", "ef_kgco2e_per_kwh", "unit", "data_class", "verified", "source", "source_url"]])
ui.note("Net emissions = (total energy - renewable electricity) x grid emission factor. Renewable electricity is assumed zero-emission and "
        "life-cycle emissions are ignored. The emission factors above carry the classification and verification status shown in the table: "
        "replace unverified values with the latest published CEA figures before using any number outside this demonstration.")
