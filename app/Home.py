"""GreenCompute India - command centre (overview) and application entry point."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

st.set_page_config(page_title="GreenCompute India | Resource Intelligence", page_icon="🌿", layout="wide",
                   initial_sidebar_state="expanded")
ui.inject_css()


def _split_unit(text: str) -> tuple[str, str]:
    """'1.23 GWh' -> ('1.23', 'GWh'); 'n/a' -> ('n/a', '')."""
    head, _, tail = text.rpartition(" ")
    return (head, tail) if head else (text, "")


def _scope_text(f: dd.Filters, total_facilities: int) -> str:
    text = f"{len(f.facilities)} of {total_facilities} facilities"
    if f.cooling_types is not None:
        text += f" · {len(f.cooling_types)} cooling system(s)"
    return text


def _header(data: dd.Data, f: dd.Filters, total_facilities: int) -> None:
    fresh = dd.data_freshness(data)
    prov = dd.provenance_status(data)
    meta = [("Reporting period", f"{f.start:%d %b %Y} – {f.end:%d %b %Y}"), ("Scope", _scope_text(f, total_facilities)),
            ("Data", "Synthetic", "synthetic")]
    if fresh:
        meta.append((f"Updated ({fresh[1]})", fresh[0]))
    meta.append(("Provenance", "Manifest verified" if prov["manifest_found"] else "Manifest not found",
                 "success" if prov["manifest_found"] else "warning"))
    ui.page_header("GreenCompute India", "Energy, water and carbon performance of the simulated Mumbai-region data-centre network. "
                   "Use the sidebar filters; every KPI and chart on every page follows the same selection.", meta)


def _kpis(daily: pd.DataFrame, prior: pd.DataFrame | None, f: dd.Filters, total_facilities: int) -> None:
    k = dd.kpis(daily)
    p = dd.kpis(prior) if prior is not None else None
    span = (pd.Timestamp(f.end) - pd.Timestamp(f.start)).days + 1
    basis = f"vs previous {span} days"

    def delta(key: str) -> str:
        return ui.delta_text(dd.pct_change(k[key], p[key]), basis) if p else ""

    e_val, e_unit = _split_unit(dd.fmt_energy(k["total_kwh"]))
    renew_delta = ""
    if p and k["renewable_share_pct"] == k["renewable_share_pct"] and p["renewable_share_pct"] == p["renewable_share_pct"]:
        diff = k["renewable_share_pct"] - p["renewable_share_pct"]
        renew_delta = f"{'▲' if diff > 0 else '▼' if diff < 0 else '■'} {diff:+.1f} pp {basis}"
    ui.kpi_row([
        dict(label="Total energy", value=e_val, unit=e_unit, sub="IT + cooling + other infrastructure", delta=delta("total_kwh")),
        dict(label="Average PUE", value=dd.fmt_num(k["pue"], 3), sub="Total ÷ IT energy (energy-weighted)", delta=delta("pue")),
        dict(label="Water consumption", value=f"{k['water_litres'] / 1e6:,.1f}", unit="ML", sub="Megalitres, simulated", delta=delta("water_litres")),
        dict(label="Net carbon emissions", value=f"{k['co2e_kg'] / 1000:,.0f}", unit="tCO2e", sub="After renewable electricity; illustrative factors",
             delta=delta("co2e_kg")),
        dict(label="Renewable share", value=dd.fmt_num(k["renewable_share_pct"], 1), unit="%", sub="Renewable ÷ total energy", delta=renew_delta),
        dict(label="Facilities analysed", value=f"{k['facilities']}", sub=f"of {total_facilities} in the dataset · {k['days']:,} days"),
    ], per_row=3)
    if p is None:
        st.caption("Period comparison unavailable: the data does not fully cover an equally long window before the selected range.")


def _charts(daily: pd.DataFrame, fac_dim: pd.DataFrame) -> None:
    m = dd.monthly(daily)
    ui.section_header("Network performance", "How much energy the selected facilities use, and how efficiently.")
    ui.chart(charts.energy_composition_trend(m), "Energy consumption over time",
             "Monthly IT, cooling and other infrastructure energy (bars, left axis) with PUE (line, right axis).")
    fac = dd.facility_summary(daily, fac_dim)
    left, right = st.columns(2, gap="large")
    with left:
        ui.chart(charts.facility_bars(fac.assign(total_gwh=fac["total_kwh"] / 1e6), "total_gwh", "Total energy, GWh"),
                 "Energy by facility", "Total facility energy over the selected period.")
    with right:
        ui.chart(charts.facility_bars(fac, "pue", "PUE", charts.T.COOLING_COLOR), "PUE by facility",
                 "Lower is more efficient. Cooling technology explains most of the spread.")
    ui.section_header("Environmental trends", "Carbon and water over time for the same selection.")
    tab_c, tab_w = st.tabs(["Carbon and renewables", "Water"])
    with tab_c:
        ui.chart(charts.emissions_trend(m), "Net emissions and renewable share",
                 "Monthly net emissions (bars) and renewable share of energy (line). Emission factors are illustrative.")
    with tab_w:
        ui.chart(charts.water_trend(dd.monthly(daily)), "Water consumption and WUE",
                 "Monthly water (bars) and Water Usage Effectiveness in litres per IT kWh (line).")


def _record_counts(data: dd.Data, daily: pd.DataFrame) -> None:
    rc = dd.record_counts(data, daily)
    funnel = dd.pipeline_funnel(data)
    ui.section_header("Record counts and reconciliation",
                      "Every count below has one definition. Nothing is hard-coded: values come from the loaded Gold tables and the "
                      "pipeline's own quality report.")
    status = {True: "Matched", False: f"Differs by {rc['difference']:+,}", None: "Not checked"}[rc["reconciled"]]
    ui.kpi_row([
        dict(label="Hourly readings in selection", value=f"{rc['selection_hours']:,}", sub="Sum of valid hours behind the filtered Gold rows"),
        dict(label="Hourly readings in Gold", value=f"{rc['gold_hours_total']:,}", sub="Same sum over all Gold data, ignoring filters"),
        dict(label="Silver output rows", value=f"{rc['silver_rows_out']:,}" if rc["silver_rows_out"] is not None else "n/a",
             sub="Per the Silver quality report" if funnel else "No quality report next to the Gold tables"),
        dict(label="Gold vs Silver", value=status, sub="Gold hourly readings compared with Silver output rows"),
    ])
    if funnel:
        ui.kpi_row([
            dict(label="Rows read (Silver input)", value=f"{funnel['rows_in']:,}", sub="Raw hourly records"),
            dict(label="Duplicates removed", value=f"{funnel['duplicates_removed']:,}", sub="Same facility and timestamp"),
            dict(label="Rejected", value=f"{funnel['rows_rejected']:,}", sub="Failed validation rules"),
            dict(label="Silver output", value=f"{funnel['rows_out']:,}", sub="Read − duplicates − rejected"),
        ])
        if funnel["unaccounted"]:
            ui.notice("warning", "Quality report does not add up",
                      f"Rows read minus duplicates minus rejected differs from the Silver output by {funnel['unaccounted']:+,} rows. "
                      "The report is shown as written; it has not been adjusted.")
    if rc["reconciled"] is False:
        ui.notice("warning", "Gold and Silver row counts differ",
                  f"Gold holds {rc['gold_hours_total']:,} hourly readings but the Silver report lists {rc['silver_rows_out']:,} output rows "
                  f"({rc['difference']:+,}). Both are shown as recorded and neither has been adjusted. The Gold figure is the one used for the "
                  "selection above, so it can be traced to the displayed rows. Check that the quality report and the Gold tables come from the same run.")
    elif rc["reconciled"] is None:
        ui.notice("info", "Silver report unavailable", "No local data-quality report was found next to the Gold tables, so Gold row counts "
                  "cannot be compared with the Silver job's output. A Spark run keeps its report in HDFS under analytical/dq.")
    else:
        ui.notice("success", "Row counts reconcile", "Hourly readings in Gold equal the rows the Silver job reported writing.")


def _provenance(data: dd.Data) -> None:
    prov = dd.provenance_status(data)
    ui.section_header("Data provenance", "What this data is, where it came from and what is not known.")
    st.markdown("".join(ui.badge(c) + " " for c in ("simulated", "publicly_reported", "derived", "estimated", "unknown")) +
                '<span style="color:#718078;font-size:.8rem"> Labels used on this dashboard. Gold metrics (PUE, WUE, CUE, shares) are '
                "<b>derived</b> from the underlying readings.</span>", unsafe_allow_html=True)
    if prov["manifest_found"]:
        ui.notice("success", "Provenance manifest verified",
                  f"data_provenance.json was found ({prov['manifest_path']}) and every dataset in it has a classification. "
                  + (f"Generated at {prov['generated_at']} by {prov['generator']}." if prov["generated_at"] else ""))
        rows = [{"Dataset": k, "Classification": dd.class_label(v.get("data_source_class")), "Rows": v.get("rows"),
                 "Description": v.get("description", "")} for k, v in data.provenance["datasets"].items() if k != "anomaly_ground_truth"]
        ui.show_df(pd.DataFrame(rows))
    else:
        known = ["Engine: " + str(prov["engine"] or "not stated"), "Run: " + str(prov["run"] or "not stated in the export catalog")]
        if prov["catalog_classification"]:
            known.append("Classification declared by the export catalog (not independently verified): " + str(prov["catalog_classification"]))
        known.append("The project documentation describes facility-level readings as synthetic; this export does not itself prove that.")
        ui.notice("warning", "Provenance manifest not found",
                  "No valid data_provenance.json was found for this data. An export catalog (_catalog.json) lists what was exported; it is "
                  "not a provenance manifest, so it has not been treated as one.")
        c1, c2 = st.columns(2, gap="large")
        with c1:
            ui.notice("info", "Known", bullets=known)
        with c2:
            ui.notice("neutral", "Unavailable", bullets=[
                "Per-dataset classification (synthetic / public / estimated)", "Generator configuration and seed", "File checksums",
                "Source attribution for tariffs and emission factors beyond the 'data_class' columns in those tables"])
        if prov["issue"]:
            ui.notice("critical", "A manifest file was found but is not usable", prov["issue"])
        with st.expander("Where the dashboard looked for a manifest"):
            st.markdown("\n".join(f"- `{p}`" for p in prov["searched"]) or "No candidate locations (the catalog names no run).")
            st.caption("To add one, place the generator's data_provenance.json next to the Gold tables.")
    with st.expander("Read the data limitations"):
        st.markdown(
            "- All operational readings are generated by a simulation. They demonstrate the platform; they are not evidence about any real facility.\n"
            "- Electricity tariffs and grid emission factors are illustrative assumptions unless accompanied by a verified source.\n"
            "- Net emissions treat renewable electricity as zero-emission and ignore life-cycle emissions.\n"
            "- Data is a batch snapshot. Nothing on these pages is real-time.\n"
            "- Anomaly flags are statistical signals that warrant investigation, not confirmed equipment failures.")


def home() -> None:
    data, f = state.require_data()
    t = data.tables
    daily_all = t["gold_daily_facility"]
    total_facilities = int(t["dim_facilities"]["facility_id"].nunique())
    daily = dd.filter_daily(daily_all, f)
    _header(data, f, total_facilities)
    if daily.empty:
        ui.empty_state("No data for the current filters. Widen the date range or select more facilities.")
    else:
        _kpis(daily, dd.previous_period(daily_all, f), f, total_facilities)
        _charts(daily, t["dim_facilities"])
    _record_counts(data, daily)
    _provenance(data)
    ui.pipeline_flow(["RAW", "BRONZE", "SILVER", "GOLD", "DASHBOARD"])


def main() -> None:
    data = state.get_data()
    if data is None:
        st.stop()
    st.session_state["gc_data"] = data
    st.session_state["gc_filters"] = state.sidebar_filters(data)
    ui.provenance_banner(data.catalog)
    overview = st.Page(home, title="Overview", default=True)
    st.navigation({
        "Command centre": [overview],
        "Analysis": [st.Page("pages/regional.py", title="Regional overview"), st.Page("pages/energy.py", title="Energy"),
                     st.Page("pages/water.py", title="Water"), st.Page("pages/carbon.py", title="Carbon")],
        "Monitoring and planning": [st.Page("pages/anomalies.py", title="Anomalies"),
                                    st.Page("pages/scenarios.py", title="Scenario simulator")],
    }).run()


main()
