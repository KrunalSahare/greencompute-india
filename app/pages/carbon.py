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
ui.page_header("Carbon", "Estimated CO2e emissions, Carbon Usage Effectiveness (CUE) and renewable electricity share.")
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
avoided = (k["co2e_gross_kg"] - k["co2e_kg"]) / 1000
ui.metric_row([
    ("Net emissions", f"{k['co2e_kg'] / 1000:,.0f} tCO2e", "after renewable electricity"),
    ("Location-based emissions", f"{k['co2e_gross_kg'] / 1000:,.0f} tCO2e", "all energy at grid average"),
    ("CUE", dd.fmt_num(k["cue"], 4), "kgCO2e per IT kWh (net)"),
    ("Renewable share", dd.fmt_num(k["renewable_share_pct"], 1) + "%", f"{avoided:,.0f} tCO2e netted off"),
    ("Electricity cost", f"INR {k['cost_inr'] / 1e7:,.2f} crore", "illustrative tariffs")])
st.markdown("")
m = dd.monthly(daily)
st.subheader("Emissions and renewable share by month")
st.plotly_chart(charts.emissions_trend(m))
c1, c2 = st.columns(2)
with c1:
    st.subheader("CUE trend")
    st.plotly_chart(charts.cue_trend(m))
with c2:
    st.subheader("Emissions by city")
    city = dd.by_dimension(daily, "city")
    city["tco2e"] = city["co2e_kg"] / 1000
    st.plotly_chart(charts.city_bars(city[["city", "tco2e"]], "tco2e", "tCO2e", charts.T.CARBON_COLOR, ",.0f"))
st.subheader("Emission-factor assumptions")
ef = t["dim_emission_factors"]
ef = ef[ef["year"].isin(daily["year"].unique())]
ui.show_df(ef[["geography", "year", "ef_kgco2e_per_kwh", "unit", "data_class", "verified", "source", "source_url"]])
ui.note("Net emissions = (total energy - renewable electricity) x grid emission factor. Renewable electricity is assumed zero-emission and "
        "life-cycle emissions are ignored. The emission factors above are illustrative and marked unverified: replace them with the latest "
        "published CEA values before using any figure outside this demonstration.")
