"""Design tokens and scoped styling for GreenCompute India.

CSS RULES (a previous broad ``[class*="st-"]`` selector broke Streamlit's Material icon font, e.g. expander arrows):
  * never select by ``[class*=...]`` and never use the universal selector;
  * the font is set once on ``.stApp`` and inherited (icon elements set their own font-family explicitly);
  * custom components live under ``.gc-*`` classes; Streamlit internals are touched only through stable
    ``data-testid`` hooks and only for colour, border and spacing - never for font-family.
tests/test_dashboard_redesign.py enforces these rules.
"""

# ---- palette -----------------------------------------------------------------------------------------------------
FOREST, EMERALD, MINT, SAGE = "#123B32", "#14745E", "#70BFA5", "#E5EEE8"
PAPER, SURFACE = "#F5F7F4", "#FFFFFF"
INK, MUTED, LINE = "#172B25", "#718078", "#DCE5DF"
AMBER, RED = "#B98A2E", "#A94B45"
PRIMARY, ALERT, WARN = EMERALD, RED, AMBER

IT_COLOR, COOLING_COLOR, OTHER_COLOR = EMERALD, MINT, "#B3C2BA"
WATER_COLOR, CARBON_COLOR, RENEWABLE_COLOR = "#3A8FA3", "#4A5D57", "#5BA776"
CATEGORICAL = [EMERALD, AMBER, WATER_COLOR, "#8C7AA8", MINT]
SEVERITY_COLORS = {"warning": AMBER, "high": "#C0703A", "critical": RED}
FONT = 'Inter, "Segoe UI", system-ui, -apple-system, BlinkMacSystemFont, sans-serif'

COOLING_LABELS = {
    "air_cooled_crac": "Air-cooled CRAC", "chilled_water": "Chilled water", "evaporative": "Evaporative",
    "free_cooling_hybrid": "Free-cooling hybrid", "liquid_cooling": "Liquid cooling"}
WATER_SOURCE_LABELS = {"municipal_supply": "Municipal supply", "treated_wastewater": "Treated wastewater",
                       "tanker": "Tanker", "borewell": "Borewell"}

# Notice / badge tones -> (accent, background, text)
TONES = {
    "info": (EMERALD, "#EDF5F0", "#1F4A3C"),
    "synthetic": (WATER_COLOR, "#EDF4F6", "#25525E"),
    "warning": (AMBER, "#FAF4E6", "#5F4A17"),
    "critical": (RED, "#F9EDEC", "#6B2B27"),
    "success": (EMERALD, "#EAF5EF", "#1F4A3C"),
    "neutral": ("#9AA8A1", "#F1F4F2", "#4A5A53"),
}

CSS = f"""
<style>
:root {{
  --gc-forest: {FOREST}; --gc-emerald: {EMERALD}; --gc-mint: {MINT}; --gc-sage: {SAGE};
  --gc-paper: {PAPER}; --gc-surface: {SURFACE}; --gc-ink: {INK}; --gc-muted: {MUTED}; --gc-line: {LINE};
}}

/* ---- page frame --------------------------------------------------------------------------------------------- */
.stApp {{ background: var(--gc-paper); color: var(--gc-ink); font-family: {FONT}; }}
[data-testid="stHeader"] {{ background: rgba(245, 247, 244, .92); }}
.block-container {{ max-width: 1440px; padding: 2.2rem 2.4rem 4rem; }}

/* ---- sidebar ------------------------------------------------------------------------------------------------- */
[data-testid="stSidebar"] {{ background: var(--gc-forest); border-right: 1px solid rgba(255,255,255,.06); }}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] label p,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] {{ color: #CFE3DA; }}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] {{ color: #9FBDB1; font-size: .74rem; }}
[data-testid="stSidebar"] hr {{ border-color: rgba(229,238,232,.14); margin: .9rem 0; }}
[data-testid="stSidebarNav"] a {{
  border-radius: 9px; margin: 2px 6px; padding: .5rem .75rem; color: #D5E6DE; transition: background .15s ease;
}}
[data-testid="stSidebarNav"] a:hover {{ background: rgba(255,255,255,.08); }}
[data-testid="stSidebarNav"] a[aria-current="page"] {{
  background: rgba(112,191,165,.20); color: #FFFFFF; box-shadow: inset 3px 0 0 var(--gc-mint);
}}
[data-testid="stSidebar"] [data-baseweb="select"] > div,
[data-testid="stSidebar"] [data-baseweb="input"] > div {{
  background: #F7FAF8; border: 1px solid #C9D8D0; border-radius: 9px;
}}
[data-testid="stSidebar"] [data-baseweb="tag"] {{ background: {SAGE}; border-radius: 6px; }}
[data-testid="stSidebar"] [data-baseweb="tag"] span {{ color: {FOREST}; }}

/* Brand: st.navigation renders the page list at the very top of the sidebar, so the brand is attached to it here. */
[data-testid="stSidebarNav"]::before {{
  content: "GreenCompute India"; display: block; color: #FFFFFF; font-weight: 750; font-size: 1.1rem; letter-spacing: -.02em;
  padding: 1.2rem .9rem .5rem; border-left: 4px solid var(--gc-mint); margin: 0 0 .6rem .6rem;
}}
.gc-side-title {{ color: #9FBDB1; font-size: .68rem; font-weight: 700; letter-spacing: .12em; text-transform: uppercase;
  margin: .2rem 0 .1rem; }}
.gc-side-status {{ background: rgba(255,255,255,.06); border: 1px solid rgba(255,255,255,.08); border-radius: 10px;
  padding: .6rem .75rem; margin-top: .4rem; }}
.gc-side-status .row {{ display: flex; justify-content: space-between; gap: .5rem; color: #CFE3DA; font-size: .74rem; line-height: 1.7; }}
.gc-side-status .row b {{ color: #FFFFFF; font-weight: 650; text-align: right; }}

/* ---- typography -------------------------------------------------------------------------------------------- */
.gc-page-head {{ margin: 0 0 1.4rem; }}
.gc-eyebrow {{ color: var(--gc-emerald); font-size: .72rem; font-weight: 750; letter-spacing: .13em; text-transform: uppercase; }}
.gc-title {{ color: var(--gc-ink); font-size: clamp(1.7rem, 2.6vw, 2.25rem); font-weight: 750; letter-spacing: -.03em;
  line-height: 1.1; margin: .35rem 0 .45rem; }}
.gc-subtitle {{ color: var(--gc-muted); font-size: .98rem; line-height: 1.55; max-width: 860px; margin: 0; }}
.gc-meta {{ display: flex; flex-wrap: wrap; gap: .45rem; margin-top: .9rem; }}
.gc-section {{ margin: 2rem 0 .8rem; }}
.gc-section-title {{ color: var(--gc-ink); font-size: 1.15rem; font-weight: 720; letter-spacing: -.02em; margin: 0; }}
.gc-section-desc {{ color: var(--gc-muted); font-size: .88rem; line-height: 1.5; margin: .2rem 0 0; max-width: 820px; }}
.gc-chart-head {{ margin: .2rem 0 .35rem; }}
.gc-chart-title {{ color: var(--gc-ink); font-size: .95rem; font-weight: 700; margin: 0; }}
.gc-chart-desc {{ color: var(--gc-muted); font-size: .8rem; margin: .1rem 0 0; line-height: 1.4; }}

/* ---- chips, badges, status ------------------------------------------------------------------------------- */
.gc-chip {{ display: inline-flex; align-items: center; gap: .4rem; background: var(--gc-surface); border: 1px solid var(--gc-line);
  border-radius: 999px; padding: .28rem .7rem; font-size: .76rem; color: var(--gc-ink); }}
.gc-chip .k {{ color: var(--gc-muted); }}
.gc-dot {{ width: 7px; height: 7px; border-radius: 50%; display: inline-block; }}
.gc-badge {{ display: inline-block; border-radius: 6px; padding: .1rem .5rem; font-size: .68rem; font-weight: 700;
  letter-spacing: .04em; text-transform: uppercase; border: 1px solid transparent; vertical-align: middle; }}

/* ---- KPI cards (one fixed height so rows stay aligned) --------------------------------------------------- */
.gc-kpi {{ background: var(--gc-surface); border: 1px solid var(--gc-line); border-radius: 14px; padding: 16px 18px 14px;
  min-height: 138px; box-sizing: border-box; display: flex; flex-direction: column; margin-bottom: .75rem; }}
.gc-kpi-label {{ color: var(--gc-muted); font-size: .72rem; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; }}
.gc-kpi-value {{ color: var(--gc-ink); font-size: clamp(1.5rem, 2.1vw, 2rem); font-weight: 750; letter-spacing: -.03em;
  line-height: 1.15; margin-top: .4rem; font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }}
.gc-kpi-unit {{ color: var(--gc-muted); font-size: .85rem; font-weight: 600; letter-spacing: 0; margin-left: .3rem; }}
.gc-kpi-sub {{ color: var(--gc-muted); font-size: .78rem; line-height: 1.35; margin-top: .35rem; }}
.gc-kpi-delta {{ color: var(--gc-muted); font-size: .75rem; margin-top: auto; padding-top: .45rem; font-variant-numeric: tabular-nums; }}
.gc-kpi-delta b {{ color: var(--gc-ink); font-weight: 700; }}

/* ---- notices and empty states --------------------------------------------------------------------------- */
.gc-notice {{ border: 1px solid var(--gc-line); border-left-width: 4px; border-radius: 10px; padding: .75rem 1rem;
  font-size: .86rem; line-height: 1.55; margin: .4rem 0 1rem; }}
.gc-notice-title {{ font-weight: 720; margin-bottom: .15rem; }}
.gc-notice ul {{ margin: .35rem 0 0; padding-left: 1.1rem; }}
.gc-empty {{ border: 1px dashed #B7C8BE; background: rgba(255,255,255,.6); border-radius: 14px; padding: 2.2rem 1.5rem;
  text-align: center; color: var(--gc-muted); font-size: .92rem; }}
.gc-empty b {{ display: block; color: var(--gc-ink); font-size: 1rem; margin-bottom: .25rem; }}
.gc-panel {{ background: var(--gc-surface); border: 1px solid var(--gc-line); border-radius: 14px; padding: 16px 18px; }}
.gc-insight {{ background: var(--gc-surface); border: 1px solid var(--gc-line); border-left: 4px solid var(--gc-mint);
  border-radius: 10px; padding: .7rem 1rem; font-size: .88rem; line-height: 1.5; margin-bottom: .55rem; }}
.gc-flow {{ display: flex; flex-wrap: wrap; align-items: center; gap: .4rem; }}
.gc-flow span {{ background: {SAGE}; color: {FOREST}; border-radius: 999px; padding: .25rem .7rem; font-size: .72rem; font-weight: 700; letter-spacing: .05em; }}
.gc-flow i {{ color: #8AA498; font-style: normal; }}

/* ---- Streamlit containers (colour/border/spacing only) -------------------------------------------------- */
[data-testid="stPlotlyChart"] {{ background: var(--gc-surface); border: 1px solid var(--gc-line); border-radius: 14px; padding: 8px 8px 2px; }}
[data-testid="stDataFrame"] {{ border: 1px solid var(--gc-line); border-radius: 12px; overflow: hidden; }}
[data-testid="stExpander"] {{ background: var(--gc-surface); border: 1px solid var(--gc-line); border-radius: 12px; }}
[data-testid="stTabs"] [data-baseweb="tab-list"] {{ gap: .25rem; }}
[data-testid="stAlert"] {{ border-radius: 10px; }}

@media (max-width: 900px) {{
  .block-container {{ padding: 1.2rem 1rem 3rem; }}
  .gc-kpi {{ min-height: 120px; padding: 14px; }}
}}
</style>
"""
