"""Plotly figure builders. Each takes already-aggregated frames from app.services.dashboard_data."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from . import theme as T


def _style(fig, height: int = 360, legend: bool = True):
    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=36, b=8), font=dict(family=T.FONT, size=12, color=T.INK),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0) if legend else None, showlegend=legend)
    fig.update_xaxes(showgrid=False, linecolor=T.LINE)
    fig.update_yaxes(gridcolor="#E7ECEA", zeroline=False)
    return fig


def energy_unit(max_kwh: float) -> tuple[float, str]:
    if max_kwh >= 1e6:
        return 1e6, "GWh"
    if max_kwh >= 1e3:
        return 1e3, "MWh"
    return 1.0, "kWh"


def energy_composition_trend(m: pd.DataFrame):
    div, unit = energy_unit(float(m["total_kwh"].max()))
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    for col, name, color in (("it_kwh", "IT", T.IT_COLOR), ("cooling_kwh", "Cooling", T.COOLING_COLOR), ("other_kwh", "Other infrastructure", T.OTHER_COLOR)):
        fig.add_trace(go.Bar(x=m["period"], y=m[col] / div, name=name, marker_color=color), secondary_y=False)
    fig.add_trace(go.Scatter(x=m["period"], y=m["pue"], name="PUE", mode="lines+markers", line=dict(color=T.INK, width=2)), secondary_y=True)
    fig.update_layout(barmode="stack")
    fig.update_yaxes(title_text=unit, secondary_y=False)
    fig.update_yaxes(title_text="PUE", secondary_y=True, showgrid=False)
    return _style(fig)


def facility_bars(summary: pd.DataFrame, metric: str, label: str, color: str = T.PRIMARY):
    s = summary.sort_values(metric, ascending=True)
    fig = go.Figure(go.Bar(x=s[metric], y=s["facility_id"], orientation="h", marker_color=color,
                           customdata=s[["city", "cooling_type"]].to_numpy(),
                           hovertemplate="%{y}<br>%{x:,.2f}<br>%{customdata[0]} / %{customdata[1]}<extra></extra>"))
    fig.update_xaxes(title_text=label)
    fig.update_layout(hovermode="closest")
    return _style(fig, height=max(260, 24 * len(s) + 80), legend=False)


def load_heatmap_fig(matrix: pd.DataFrame, unit: str, title: str):
    fig = go.Figure(go.Heatmap(z=matrix.values, x=[f"{h:02d}" for h in matrix.columns], y=list(matrix.index),
                               colorscale=[[0, "#EAF1F3"], [1, T.PRIMARY]], colorbar=dict(title=unit),
                               hovertemplate="%{y} %{x}:00<br>%{z:,.2f}<extra></extra>"))
    fig.update_xaxes(title_text="Hour of day (IST)")
    fig.update_layout(title=dict(text=title, font=dict(size=13)), hovermode="closest")
    return _style(fig, height=320, legend=False)


def cooling_temperature_fig(g: pd.DataFrame):
    g = g.assign(label=g["cooling_type"].map(T.COOLING_LABELS).fillna(g["cooling_type"]))
    fig = px.line(g.sort_values("temp_bin"), x="temp_bin", y="cooling_per_it_kwh", color="label", markers=True,
                  color_discrete_sequence=T.CATEGORICAL, labels={"temp_bin": "Daily mean ambient temperature (C)",
                                                                  "cooling_per_it_kwh": "Cooling kWh per IT kWh", "label": ""})
    return _style(fig)


def city_bars(df: pd.DataFrame, value: str, label: str, color: str = T.PRIMARY, fmt: str = ",.2f"):
    s = df.sort_values(value, ascending=False)
    fig = go.Figure(go.Bar(x=s.iloc[:, 0], y=s[value], marker_color=color, text=s[value], texttemplate="%{text:" + fmt + "}",
                           textposition="outside"))
    fig.update_yaxes(title_text=label)
    fig.update_layout(hovermode="closest")
    return _style(fig, height=300, legend=False)


def facility_map(summary: pd.DataFrame):
    s = summary.dropna(subset=["latitude", "longitude"])
    fig = px.scatter_geo(s, lat="latitude", lon="longitude", size="total_kwh", color="pue", hover_name="facility_id",
                         hover_data={"city": True, "cooling_type": True, "total_kwh": ":,.0f", "pue": ":.3f", "latitude": False, "longitude": False},
                         color_continuous_scale=["#9CC7D4", T.PRIMARY, "#12394A"], size_max=26)
    fig.update_geos(fitbounds="locations", showcountries=True, countrycolor=T.LINE, showland=True, landcolor="#EEF1F0",
                    showocean=True, oceancolor="#F6F8F7", resolution=50)
    fig.update_layout(height=360, margin=dict(l=0, r=0, t=0, b=0), coloraxis_colorbar=dict(title="PUE"))
    return fig


def water_trend(m: pd.DataFrame, by: str | None = None):
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    if by and by in m.columns:
        for i, (k, g) in enumerate(m.groupby(by)):
            fig.add_trace(go.Bar(x=g["period"], y=g["water_litres"] / 1e6, name=T.COOLING_LABELS.get(k, k),
                                 marker_color=T.CATEGORICAL[i % 5]), secondary_y=False)
        fig.update_layout(barmode="stack")
        tot = m.groupby("period", as_index=False)[["water_litres", "it_kwh"]].sum()
        tot["wue"] = tot["water_litres"] / tot["it_kwh"]
    else:
        fig.add_trace(go.Bar(x=m["period"], y=m["water_litres"] / 1e6, name="Water", marker_color=T.WATER_COLOR), secondary_y=False)
        tot = m
    fig.add_trace(go.Scatter(x=tot["period"], y=tot["wue"], name="WUE (L/kWh)", mode="lines+markers", line=dict(color=T.INK, width=2)), secondary_y=True)
    fig.update_yaxes(title_text="Megalitres", secondary_y=False)
    fig.update_yaxes(title_text="WUE, L per IT kWh", secondary_y=True, showgrid=False)
    return _style(fig)


def wue_by_cooling(df: pd.DataFrame):
    s = df.assign(label=df["cooling_type"].map(T.COOLING_LABELS).fillna(df["cooling_type"])).sort_values("wue")
    fig = go.Figure(go.Bar(x=s["wue"], y=s["label"], orientation="h", marker_color=T.WATER_COLOR,
                           text=s["wue"], texttemplate="%{text:.2f}", textposition="outside"))
    fig.update_xaxes(title_text="WUE, litres per IT kWh")
    fig.update_layout(hovermode="closest")
    return _style(fig, height=280, legend=False)


def water_source_fig(w: pd.DataFrame):
    labels = w["water_source"].map(T.WATER_SOURCE_LABELS).fillna(w["water_source"])
    fig = go.Figure(go.Bar(x=w["share_pct"], y=labels, orientation="h", marker_color=T.WATER_COLOR,
                           text=w["share_pct"], texttemplate="%{text:.1f}%", textposition="outside",
                           customdata=w[["facilities"]].to_numpy(), hovertemplate="%{y}<br>%{x:.1f}% of water<br>%{customdata[0]} facilities<extra></extra>"))
    fig.update_xaxes(title_text="Share of water consumed (%)", range=[0, max(100, float(w["share_pct"].max()) * 1.15)])
    fig.update_layout(hovermode="closest")
    return _style(fig, height=260, legend=False)


def emissions_trend(m: pd.DataFrame):
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Bar(x=m["period"], y=m["co2e_kg"] / 1000, name="Net emissions (tCO2e)", marker_color=T.CARBON_COLOR), secondary_y=False)
    fig.add_trace(go.Scatter(x=m["period"], y=m["renewable_share_pct"], name="Renewable share (%)", mode="lines+markers",
                             line=dict(color=T.RENEWABLE_COLOR, width=2)), secondary_y=True)
    fig.update_yaxes(title_text="tCO2e", secondary_y=False)
    fig.update_yaxes(title_text="Renewable share, %", secondary_y=True, showgrid=False, range=[0, 100])
    return _style(fig)


def cue_trend(m: pd.DataFrame):
    fig = go.Figure(go.Scatter(x=m["period"], y=m["cue"], mode="lines+markers", name="CUE", line=dict(color=T.CARBON_COLOR, width=2)))
    fig.update_yaxes(title_text="CUE, kgCO2e per IT kWh")
    return _style(fig, height=280, legend=False)


def anomaly_timeline(an: pd.DataFrame):
    fig = px.scatter(an, x="event_time", y="facility_id", color="severity", symbol="anomaly_type",
                     color_discrete_map=T.SEVERITY_COLORS, category_orders={"severity": ["warning", "high", "critical"]},
                     hover_data={"explanation": True, "event_time": "|%Y-%m-%d %H:%M"})
    fig.update_traces(marker=dict(size=8, opacity=0.8))
    fig.update_layout(hovermode="closest")
    return _style(fig, height=max(300, 26 * an["facility_id"].nunique() + 120))


def anomaly_matrix_fig(mat: pd.DataFrame):
    fig = go.Figure(go.Heatmap(z=mat.values, x=[c.strftime("%b %Y") for c in mat.columns], y=list(mat.index),
                               colorscale=[[0, "#F3F6F5"], [1, T.ALERT]], colorbar=dict(title="events"),
                               hovertemplate="%{y} %{x}<br>%{z} events<extra></extra>"))
    fig.update_layout(hovermode="closest")
    return _style(fig, height=max(260, 24 * len(mat) + 100), legend=False)


def anomaly_counts_fig(counts: pd.DataFrame):
    fig = px.bar(counts, x="anomaly_type", y="events", color="severity", color_discrete_map=T.SEVERITY_COLORS,
                 category_orders={"severity": ["warning", "high", "critical"]})
    fig.update_layout(barmode="stack", hovermode="closest")
    return _style(fig, height=300)


def observed_vs_baseline(series: pd.DataFrame, value: str, title: str):
    """Observed vs same-hour baseline for one facility/metric (used on the anomaly page)."""
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=series["event_time"], y=series["baseline_mean"], mode="markers", name="Baseline mean",
                             marker=dict(color=T.OTHER_COLOR, size=7)))
    fig.add_trace(go.Scatter(x=series["event_time"], y=series["observed"], mode="markers", name="Observed",
                             marker=dict(color=T.ALERT, size=8)))
    fig.update_layout(title=dict(text=title, font=dict(size=13)), hovermode="closest")
    return _style(fig, height=300)


def scenario_delta_fig(result):
    labels = [("total_kwh", "Electricity"), ("cost_inr", "Electricity cost"), ("co2e_kg", "CO2e emissions"), ("water_litres", "Water")]
    vals = [result.delta_pct[k] for k, _ in labels]
    colors = [T.RENEWABLE_COLOR if v <= 0 else T.WARN for v in vals]
    fig = go.Figure(go.Bar(x=vals, y=[n for _, n in labels], orientation="h", marker_color=colors,
                           text=vals, texttemplate="%{text:+.1f}%", textposition="outside"))
    span = max([abs(v) for v in vals] + [5.0]) * 1.4
    fig.update_xaxes(title_text="Change vs baseline (%)", range=[-span, span], zeroline=True, zerolinecolor=T.INK)
    fig.update_layout(hovermode="closest")
    return _style(fig, height=260, legend=False)
