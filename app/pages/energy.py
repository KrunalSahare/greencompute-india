"""Energy intelligence: IT, cooling, total energy, PUE, trends, facility comparison, heatmaps, cooling drivers."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Energy", "IT load, cooling load, total facility energy and PUE.")
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
ui.metric_row([
    ("IT energy", dd.fmt_energy(k["it_kwh"]), ""), ("Cooling energy", dd.fmt_energy(k["cooling_kwh"]), f"{dd.fmt_num(k['cooling_share_pct'], 1)}% of total"),
    ("Total facility energy", dd.fmt_energy(k["total_kwh"]), ""), ("PUE", dd.fmt_num(k["pue"], 3), "total / IT"),
    ("Electricity cost", f"INR {k['cost_inr'] / 1e7:,.2f} crore", "illustrative tariffs")])
st.markdown("")
tab_trend, tab_fac, tab_heat, tab_cool = st.tabs(["Trends", "Facility comparison", "Load heatmap", "Cooling drivers"])

with tab_trend:
    m = dd.monthly(daily)
    st.plotly_chart(charts.energy_composition_trend(m))
    y = dd.yearly(daily)
    if len(y) > 1:
        st.subheader("Yearly totals")
        yy = y[["year", "it_kwh", "cooling_kwh", "total_kwh", "pue"]].copy()
        for c in ("it_kwh", "cooling_kwh", "total_kwh"):
            yy[c] = yy[c] / 1e6
        ui.show_df(yy.rename(columns={"it_kwh": "IT (GWh)", "cooling_kwh": "Cooling (GWh)", "total_kwh": "Total (GWh)", "pue": "PUE"}).round(3))
        st.caption("Years may be partial; see the date range in the sidebar.")

with tab_fac:
    fac = dd.facility_summary(daily, t["dim_facilities"])
    metric = st.radio("Compare by", ["PUE", "Total energy", "Cooling share"], horizontal=True)
    if metric == "PUE":
        st.plotly_chart(charts.facility_bars(fac, "pue", "PUE"))
    elif metric == "Total energy":
        fac = fac.assign(total_gwh=fac["total_kwh"] / 1e6)
        st.plotly_chart(charts.facility_bars(fac, "total_gwh", "Total energy, GWh"))
    else:
        st.plotly_chart(charts.facility_bars(fac, "cooling_share_pct", "Cooling share of total energy, %", charts.T.COOLING_COLOR))
    st.caption("Hover for city and cooling technology. Facilities differ in cooling technology, which explains most of the PUE spread.")

with tab_heat:
    options = {"Total load (kWh per hour, summed over selected facilities)": "avg_total_kwh",
               "Cooling load (kWh per hour, summed over selected facilities)": "avg_cooling_kwh", "PUE (energy-weighted)": "pue"}
    metric = st.selectbox("Heatmap metric", list(options))
    key = options[metric]
    mat = dd.load_heatmap(t["gold_hourly_profile"], f, key)
    if mat.empty:
        ui.empty_state()
    else:
        st.plotly_chart(charts.load_heatmap_fig(mat, "PUE" if key == "pue" else "kWh/h", metric.split(" (")[0]))
        st.caption("Average over the whole period, by weekday and hour of day. This profile is not filtered by the date range.")

with tab_cool:
    g = dd.cooling_vs_temperature(daily)
    if g.empty:
        ui.empty_state("No temperature data for this selection.")
    else:
        st.plotly_chart(charts.cooling_temperature_fig(g))
        corr = dd.daily_drivers_correlation(daily).round(3)
        ui.show_df(corr.rename(columns={"r_temperature": "r (cooling intensity vs temperature)", "r_humidity": "r (vs humidity)"}))
        st.caption("Daily data. Cooling intensity = cooling kWh per IT kWh; each technology responds differently to ambient temperature.")
    model = data.cooling_model
    if model:
        mm = model["metrics"]
        st.subheader("Optional model: predicting hourly cooling energy")
        ui.show_df(pd.DataFrame([
            {"model": "Cooling-type regression (IT load, temperature, humidity)", **{k_: round(v, 4) for k_, v in mm["model"].items()}},
            {"model": "Naive baseline (IT load x mean ratio, no weather)", **{k_: round(v, 4) for k_, v in mm["naive_baseline_no_weather"].items()}}]))
        ui.note(model["disclaimer"] + f" Trained on {mm['n_train']:,} hours, evaluated on the later {mm['n_test']:,} hours.")
