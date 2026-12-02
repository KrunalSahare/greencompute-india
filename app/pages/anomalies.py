"""Anomaly detection: abnormal energy, cooling, water and PUE readings and missing hourly data."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import streamlit as st  # noqa: E402

from app.components import charts, state, ui  # noqa: E402
from app.services import dashboard_data as dd  # noqa: E402
from common.anomaly_params import DEFAULT_PARAMS as P  # noqa: E402

SEVERITIES = ["warning", "high", "critical"]

data, f = state.require_data()
t = data.tables
ui.page_header("Anomalies", "Statistically unusual readings, with the evidence for each one. Flags are signals to investigate, not confirmed faults.",
               ui.scope_meta(f))
all_types = sorted(t["gold_anomalies"]["anomaly_type"].unique()) if len(t["gold_anomalies"]) else []
c1, c2 = st.columns(2, gap="large")
types = c1.multiselect("Anomaly type", all_types, default=all_types)
sev = c2.multiselect("Severity", SEVERITIES, default=SEVERITIES)
an = dd.filter_anomalies(t["gold_anomalies"], f, types, sev)
if an.empty:
    ui.empty_state("No anomalies match the current filters.", "No anomalies")
else:
    s = dd.anomaly_summary(an)
    sv = s["by_severity"]
    ui.kpi_row([
        dict(label="Anomalies", value=f"{s['total']:,}", sub="In the current selection"),
        dict(label="Critical", value=f"{sv.get('critical', 0):,}", sub="Strongest deviations"),
        dict(label="High", value=f"{sv.get('high', 0):,}", sub="Large deviations"),
        dict(label="Warning", value=f"{sv.get('warning', 0):,}", sub="Moderate deviations"),
        dict(label="Facilities affected", value=f"{an['facility_id'].nunique()}", sub=f"of {len(f.facilities)} selected"),
    ])
    ui.section_header("When and where", "Trend over time, severity mix and which facilities are affected.")
    ui.chart(charts.anomaly_trend_fig(dd.anomaly_monthly_counts(an)), "Anomalies per month", "Stacked by severity.", "derived")
    left, right = st.columns(2, gap="large")
    with left:
        counts = an.groupby(["anomaly_type", "severity"], as_index=False).size().rename(columns={"size": "events"})
        ui.chart(charts.anomaly_counts_fig(counts), "By type and severity", "Which kinds of anomaly dominate.", "derived")
    with right:
        ui.chart(charts.anomaly_facility_fig(dd.anomaly_by_facility(an)), "By facility", "Events per facility, stacked by severity.", "derived")
    ui.chart(charts.anomaly_timeline(an), "Timeline", "Every event; colour = severity, marker shape = type. Hover for the explanation.", "derived")
    ui.chart(charts.anomaly_matrix_fig(dd.anomaly_monthly_matrix(an)), "Events per facility per month", "Darker cells mark unusual months for a facility.", "derived")

    ui.section_header("Evidence", "Most severe first. Up to 500 rows are shown.")
    rank = an["severity"].map({"critical": 3, "high": 2, "warning": 1})
    detail = an.assign(_rank=rank).sort_values(["_rank", "zscore"], ascending=False).drop(columns="_rank").head(500)
    ui.severity_table(detail[["event_ts", "facility_id", "anomaly_type", "severity", "observed", "baseline_mean", "zscore", "explanation"]].round(3))
    with_baseline = an[an["baseline_mean"].notna()]
    if len(with_baseline):
        pick = st.selectbox("Compare observed vs baseline for", sorted(with_baseline["facility_id"].unique()))
        sub = with_baseline[with_baseline["facility_id"] == pick]
        ui.chart(charts.observed_vs_baseline(sub, "observed", f"{pick}: observed value vs same-hour baseline mean"),
                 f"{pick}: observed vs baseline", "Each point is one flagged hour.", "derived")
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
