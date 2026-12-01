"""Sustainability scenario simulator: baseline vs proposed."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

import pandas as pd  # noqa: E402

from analytics import scenarios as sc  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Scenario simulator", "Change efficiency assumptions and compare against the baseline for your selected scope. Results are arithmetic on your assumptions, not forecasts.", ui.scope_meta(f))
daily = dd.filter_daily(t["gold_daily_facility"], f)
base = dd.scenario_baseline(daily)
if base is None:
    ui.empty_state()
    st.stop()
ui.notice("synthetic", "Baseline", f"The selected facilities, annualised from {daily['date'].nunique()} days of simulated data. "
          f"Effective tariff INR {base.tariff_inr_per_kwh:,.2f}/kWh and grid factor {base.ef_kgco2e_per_kwh:.3f} kgCO2e/kWh are illustrative assumptions.")

left, right = st.columns([2, 3], gap="large")
with left:
    ui.section_header("Assumptions", "Move a slider to change one input; everything else stays at the baseline.")
    it_change = st.slider("IT electricity demand change (%)", -50, 100, 0, 1)
    change_pue = st.checkbox("Set a target PUE", value=False)
    target = st.slider("Target PUE", 1.02, round(max(base.pue * 1.1, 1.3), 2), round(base.pue, 2), 0.01, disabled=not change_pue)
    cooling_gain = st.slider("Cooling efficiency improvement (% less cooling energy)", 0, 50, 0, 1)
    renew = st.slider("Renewable electricity share (%)", 0, 100, int(round(base.renewable_share_pct)), 1)
    water_red = st.slider("Water consumption reduction (%)", 0, 80, 0, 1)
    try:
        result = sc.simulate(base, sc.Proposal(it_demand_change_pct=float(it_change), target_pue=float(target) if change_pue else None,
                                               cooling_efficiency_gain_pct=float(cooling_gain), renewable_share_pct=float(renew),
                                               water_reduction_pct=float(water_red)))
    except ValueError as exc:
        st.error(f"Invalid assumptions: {exc}")
        st.stop()
with right:
    ui.section_header("Projected change per year", "Scenario compared with the baseline.")
    d = result.delta_pct
    ui.kpi_row([
        dict(label="Electricity", value=f"{result.proposed.total_kwh / 1e6:,.2f}", unit="GWh", sub=f"{d['total_kwh']:+.1f}% vs baseline"),
        dict(label="Cost", value=f"INR {result.proposed.cost_inr / 1e7:,.2f}", unit="crore", sub=f"{d['cost_inr']:+.1f}% vs baseline"),
        dict(label="Net CO2e", value=f"{result.proposed.co2e_kg / 1000:,.0f}", unit="t", sub=f"{d['co2e_kg']:+.1f}% vs baseline"),
        dict(label="Water", value=f"{result.proposed.water_litres / 1e6:,.1f}", unit="ML", sub=f"{d['water_litres']:+.1f}% vs baseline"),
    ], per_row=2)
    ui.chart(charts.scenario_delta_fig(result), "Change vs baseline", "Negative values mean a reduction.", "derived")

ui.section_header("What this scenario changes")
changed = []
if it_change:
    changed.append(f"IT electricity demand {it_change:+d}%")
if change_pue:
    changed.append(f"target PUE {target:.2f} (baseline {base.pue:.2f})")
if cooling_gain:
    changed.append(f"cooling energy reduced by {cooling_gain}%")
if renew != int(round(base.renewable_share_pct)):
    changed.append(f"renewable share {renew}% (baseline {base.renewable_share_pct:.0f}%)")
if water_red:
    changed.append(f"water consumption reduced by {water_red}%")
if changed:
    ui.notice("info", "Assumptions applied", bullets=changed)
else:
    ui.notice("neutral", "No assumptions changed", "The scenario equals the baseline, so every change below is zero.")
dp = result.delta_pct
ui.insight(f"Electricity changes by {dp['total_kwh']:+.1f}%, cost by {dp['cost_inr']:+.1f}%, net emissions by {dp['co2e_kg']:+.1f}% "
           f"and water by {dp['water_litres']:+.1f}% against the baseline for this selection, annualised.")
ui.chart(charts.scenario_compare_fig(result), "Baseline vs scenario", "Each panel uses its own unit.", "derived")

b, p, dl = result.baseline.as_dict(), result.proposed.as_dict(), result.delta
rows = [("IT energy (GWh)", "it_kwh", 1e6), ("Cooling energy (GWh)", "cooling_kwh", 1e6), ("Total energy (GWh)", "total_kwh", 1e6),
        ("PUE", "pue", 1), ("Renewable share (%)", "renewable_share_pct", 1), ("Electricity cost (INR crore)", "cost_inr", 1e7),
        ("Net emissions (tCO2e)", "co2e_kg", 1e3), ("CUE (kgCO2e/kWh)", "cue", 1), ("Water (megalitres)", "water_litres", 1e6), ("WUE (L/kWh)", "wue", 1)]
ui.chart_header("All metrics", "Baseline, scenario and the change between them.")
ui.show_df(pd.DataFrame([{"Metric": n, "Baseline": b[k] / s, "Proposed": p[k] / s, "Change": dl[k] / s,
                          "Change %": result.delta_pct[k]} for n, k, s in rows]).round(3))
ui.notice("info", body="Results are arithmetic on the assumptions above, not forecasts of real savings. A target PUE and a cooling improvement both reduce "
        "cooling energy; if you set both, the cooling improvement is applied on top of the overhead implied by the target PUE.")

with st.expander("Save this scenario to MySQL"):
    name = st.text_input("Scenario name", value="Untitled scenario")
    if st.button("Save scenario"):
        try:
            from ingestion.loaders.mysql_loader import ScenarioStore, connect_mysql

            conn = connect_mysql()
            try:
                sid = ScenarioStore(conn).save(name, ", ".join(f.facilities)[:200], base, {"it_demand_change_pct": it_change,
                                               "target_pue": target if change_pue else None, "cooling_efficiency_gain_pct": cooling_gain,
                                               "renewable_share_pct": renew, "water_reduction_pct": water_red},
                                               {"delta": result.delta, "delta_pct": result.delta_pct})
            finally:
                conn.close()
            st.success(f"Saved as scenario {sid}.")
        except Exception as exc:  # noqa: BLE001
            st.warning(f"MySQL is not configured or not reachable, so nothing was saved ({exc}). See the MySQL section of the README.")
