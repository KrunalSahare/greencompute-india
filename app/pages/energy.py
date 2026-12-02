"""Energy intelligence: IT, cooling, total energy, PUE, trends, facility comparison, hourly profile and peaks, cooling drivers."""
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
ui.page_header("Energy", "IT load, cooling load, total facility energy and PUE for the selected facilities and period.", ui.scope_meta(f))
daily = dd.filter_daily(t["gold_daily_facility"], f)
if daily.empty:
    ui.empty_state()
    st.stop()
k = dd.kpis(daily)
ui.kpi_row([
    dict(label="IT energy", value=dd.fmt_energy(k["it_kwh"]), sub="Servers, storage and network"),
    dict(label="Cooling energy", value=dd.fmt_energy(k["cooling_kwh"]), sub=f"{dd.fmt_num(k['cooling_share_pct'], 1)}% of total energy"),
    dict(label="Total facility energy", value=dd.fmt_energy(k["total_kwh"]), sub="Facility meter boundary"),
    dict(label="PUE", value=dd.fmt_num(k["pue"], 3), sub="Total ÷ IT energy"),
    dict(label="Cooling share", value=dd.fmt_num(k["cooling_share_pct"], 1), unit="%", sub="Cooling ÷ total energy"),
    dict(label="Electricity cost", value=f"INR {k['cost_inr'] / 1e7:,.2f}", unit="crore", sub="Illustrative tariffs"),
], per_row=3)

fac = dd.facility_summary(daily, t["dim_facilities"])
peak = dd.peak_days(daily, 1)
ui.section_header("Efficiency insights", "Facts computed from the current selection.")
if len(fac) > 1:
    best, worst = fac.sort_values("pue").iloc[0], fac.sort_values("pue").iloc[-1]
    ui.insight(f"Most efficient facility: {best['facility_id']} (PUE {best['pue']:.3f}, {charts.T.COOLING_LABELS.get(best['cooling_type'], best['cooling_type'])}). "
               f"Least efficient: {worst['facility_id']} (PUE {worst['pue']:.3f}, {charts.T.COOLING_LABELS.get(worst['cooling_type'], worst['cooling_type'])}).")
if not peak.empty:
    ui.insight(f"Highest-consumption day: {peak.iloc[0]['date']:%d %b %Y} with {dd.fmt_energy(peak.iloc[0]['total_kwh'])} across the selected facilities.")

tab_trend, tab_fac, tab_heat, tab_cool = st.tabs(["Trends", "Facility comparison", "Hourly profile and peaks", "Cooling drivers"])

with tab_trend:
    grain = st.radio("Granularity", ["Monthly", "Daily"], horizontal=True)
    if grain == "Monthly":
        ui.chart(charts.energy_composition_trend(dd.monthly(daily)), "Monthly energy and PUE",
                 "IT, cooling and other infrastructure energy (bars) with PUE (line).")
    else:
        ui.chart(charts.daily_energy_fig(dd.daily_series(daily)), "Daily energy", "Stacked IT, cooling and other infrastructure energy per day.")
    y = dd.yearly(daily)
    if len(y) > 1:
        ui.chart_header("Yearly totals", "Years may be partial; see the reporting period above.")
        yy = y[["year", "it_kwh", "cooling_kwh", "total_kwh", "pue"]].copy()
        for c in ("it_kwh", "cooling_kwh", "total_kwh"):
            yy[c] = yy[c] / 1e6
        ui.show_df(yy.rename(columns={"it_kwh": "IT (GWh)", "cooling_kwh": "Cooling (GWh)", "total_kwh": "Total (GWh)", "pue": "PUE"}).round(3))

with tab_fac:
    metric = st.radio("Compare by", ["PUE", "Total energy", "Cooling share"], horizontal=True)
    if metric == "PUE":
        ui.chart(charts.facility_bars(fac, "pue", "PUE"), "PUE by facility", "Hover for city and cooling technology.")
        if len(fac) > 1:
            ui.chart(charts.pue_distribution_fig(daily), "Spread of daily PUE", "Each box covers the middle half of a facility's daily PUE values.")
    elif metric == "Total energy":
        ui.chart(charts.facility_bars(fac.assign(total_gwh=fac["total_kwh"] / 1e6), "total_gwh", "Total energy, GWh"), "Total energy by facility")
    else:
        ui.chart(charts.facility_bars(fac, "cooling_share_pct", "Cooling share of total energy, %", charts.T.COOLING_COLOR),
                 "Cooling share by facility", "Cooling energy as a share of the facility's total.")
    st.caption("Facilities differ in cooling technology, which explains most of the PUE spread.")

with tab_heat:
    options = {"Total load (kWh per hour, summed over selected facilities)": "avg_total_kwh",
               "Cooling load (kWh per hour, summed over selected facilities)": "avg_cooling_kwh", "PUE (energy-weighted)": "pue"}
    metric = st.selectbox("Metric", list(options))
    key = options[metric]
    unit = "PUE" if key == "pue" else "kWh/h"
    with ui.loading("Building the hourly profile ..."):
        mat = dd.load_heatmap(t["gold_hourly_profile"], f, key)
    if mat.empty:
        ui.empty_state()
    else:
        ui.chart(charts.load_heatmap_fig(mat, unit, metric.split(" (")[0]), "Weekday and hour heatmap",
                 "Average over the whole period. This profile is not filtered by the date range.")
        ui.chart(charts.hourly_profile_fig(mat, unit), "Hourly profile", "Mean by hour of day, with the range across weekdays.")
        left, right = st.columns(2, gap="large")
        with left:
            ui.chart_header("Peak weekday-hours", "Highest cells of the heatmap above.")
            ph = dd.peak_hours(mat, 5)
            ph["hour"] = ph["hour"].map(lambda h: f"{h:02d}:00")
            ui.show_df(ph.rename(columns={"weekday": "Weekday", "hour": "Hour (IST)", "value": unit}).round(3))
        with right:
            ui.chart_header("Peak days", "Highest total energy days in the selected period.")
            pdays = dd.peak_days(daily, 5)
            pdays = pdays.assign(date=pdays["date"].dt.strftime("%Y-%m-%d"), **{c: pdays[c] / 1e3 for c in ("total_kwh", "it_kwh", "cooling_kwh")})
            ui.show_df(pdays.rename(columns={"date": "Date", "total_kwh": "Total (MWh)", "it_kwh": "IT (MWh)", "cooling_kwh": "Cooling (MWh)", "pue": "PUE"}).round(3))

with tab_cool:
    g = dd.cooling_vs_temperature(daily)
    if g.empty:
        ui.empty_state("No temperature data for this selection.")
    else:
        ui.chart(charts.cooling_temperature_fig(g), "Cooling intensity vs temperature",
                 "Daily data. Cooling intensity = cooling kWh per IT kWh; each technology responds differently to ambient temperature.")
        corr = dd.daily_drivers_correlation(daily).round(3)
        ui.show_df(corr.rename(columns={"r_temperature": "r (cooling intensity vs temperature)", "r_humidity": "r (vs humidity)"}))
    model = data.cooling_model
    if model:
        mm = model["metrics"]
        ui.section_header("Optional model: predicting hourly cooling energy")
        ui.show_df(pd.DataFrame([
            {"model": "Cooling-type regression (IT load, temperature, humidity)", **{k_: round(v, 4) for k_, v in mm["model"].items()}},
            {"model": "Naive baseline (IT load x mean ratio, no weather)", **{k_: round(v, 4) for k_, v in mm["naive_baseline_no_weather"].items()}}]))
        ui.note(model["disclaimer"] + f" Trained on {mm['n_train']:,} hours, evaluated on the later {mm['n_test']:,} hours.")
