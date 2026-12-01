"""Anomaly detection: abnormal energy, cooling, water and PUE readings and missing hourly data."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402

import pandas as pd  # noqa: E402

from common.anomaly_params import DEFAULT_PARAMS as P  # noqa: E402

data, f = state.require_data()
t = data.tables
ui.page_header("Anomalies", "Statistically unusual readings, with the evidence for each one.")
all_types = sorted(t["gold_anomalies"]["anomaly_type"].unique()) if len(t["gold_anomalies"]) else []
c1, c2 = st.columns(2)
types = c1.multiselect("Anomaly type", all_types, default=all_types)
sev = c2.multiselect("Severity", ["warning", "high", "critical"], default=["warning", "high", "critical"])
an = dd.filter_anomalies(t["gold_anomalies"], f, types, sev)
if an.empty:
    ui.empty_state("No anomalies match the current filters.")
else:
    s = dd.anomaly_summary(an)
    ui.metric_row([("Anomalies", f"{s['total']:,}", "in selection"),
                   ("Critical", f"{s['by_severity'].get('critical', 0):,}", ""), ("High", f"{s['by_severity'].get('high', 0):,}", ""),
                   ("Warning", f"{s['by_severity'].get('warning', 0):,}", ""),
                   ("Facilities affected", f"{an['facility_id'].nunique()}", "")])
    st.markdown("")
    st.subheader("Timeline")
    st.plotly_chart(charts.anomaly_timeline(an))
    left, right = st.columns(2)
    with left:
        st.subheader("By type and severity")
        counts = an.groupby(["anomaly_type", "severity"], as_index=False).size().rename(columns={"size": "events"})
        st.plotly_chart(charts.anomaly_counts_fig(counts))
    with right:
        st.subheader("Historical comparison: events per facility per month")
        st.plotly_chart(charts.anomaly_matrix_fig(dd.anomaly_monthly_matrix(an)))
    st.subheader("Evidence")
    rank = an["severity"].map({"critical": 3, "high": 2, "warning": 1})
    detail = an.assign(_rank=rank).sort_values(["_rank", "zscore"], ascending=False).drop(columns="_rank").head(500)
    ui.show_df(detail[["event_ts", "facility_id", "anomaly_type", "severity", "observed", "baseline_mean", "zscore", "explanation"]].round(3))
    st.caption("Showing at most 500 rows, most severe first.")
    with_baseline = an[an["baseline_mean"].notna()]
    if len(with_baseline):
        pick = st.selectbox("Compare observed vs baseline for", sorted(with_baseline["facility_id"].unique()))
        sub = with_baseline[with_baseline["facility_id"] == pick]
        st.plotly_chart(charts.observed_vs_baseline(sub, "observed", f"{pick}: observed value vs same-hour baseline mean"))
with st.expander("How anomalies are detected"):
    st.markdown(
        f"For every facility and hour of day, the baseline is the mean and standard deviation of the **previous {P.window} readings at the same "
        f"hour** (at least {P.min_periods}). Using the same hour removes the daily load cycle, and excluding the current value stops an "
        f"anomaly from hiding itself. The score is z = (value - mean) / max(std, floor x mean), where the floor stops a naturally steady "
        f"signal from producing huge scores.\n\n"
        f"- **Energy spike**: total energy with z >= {P.z_threshold:g}\n- **Cooling anomaly**: cooling kWh per IT kWh, z >= {P.z_threshold:g}\n"
        f"- **Water anomaly**: litres per IT kWh, z >= {P.z_threshold:g}\n- **High PUE**: z >= {P.z_threshold:g} or PUE above {P.pue_max:g}\n"
        f"- **Missing readings**: gaps in a facility's hourly series\n\nSeverity: critical z >= {P.z_critical:g}, high z >= {P.z_high:g} "
        f"or PUE above {P.pue_max:g}, otherwise warning.")
    ui.note("Only upward deviations are flagged. On synthetic data with injected faults the method was measured at about 97 to 100 percent "
            "event recall and no false alarms on clean data (see docs/anomaly_detection.md); the injected faults are fairly strong, so this "
            "says little about subtle real-world problems.")
