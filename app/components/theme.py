"""Visual design tokens and global styling for GreenCompute India."""

# A calm climate-tech palette: deep forest, mineral green, warm amber and clean paper.
INK, MUTED, PAPER, SURFACE, LINE = "#142B29", "#60736F", "#F3F7F5", "#FFFFFF", "#DCE7E2"
PRIMARY = "#14745E"
IT_COLOR, COOLING_COLOR, OTHER_COLOR = "#177B87", "#D99A38", "#9AA9A5"
WATER_COLOR, CARBON_COLOR, RENEWABLE_COLOR = "#3284A1", "#435B59", "#3B9A70"
ALERT, WARN = "#B7473E", "#C98B2C"
CATEGORICAL = ["#177B87", "#D99A38", "#3B9A70", "#9B79B4", "#4B91B8"]
SEVERITY_COLORS = {"warning": "#C98B2C", "high": "#D16A35", "critical": "#A83232"}
FONT = '"Segoe UI", "Inter", system-ui, -apple-system, BlinkMacSystemFont, sans-serif'

COOLING_LABELS = {
    "air_cooled_crac": "Air-cooled CRAC", "chilled_water": "Chilled water", "evaporative": "Evaporative",
    "free_cooling_hybrid": "Free-cooling hybrid", "liquid_cooling": "Liquid cooling"}
WATER_SOURCE_LABELS = {"municipal_supply": "Municipal supply", "treated_wastewater": "Treated wastewater",
                       "tanker": "Tanker", "borewell": "Borewell"}

CSS = f"""
<style>
:root {{
  --gc-ink: {INK};
  --gc-muted: {MUTED};
  --gc-paper: {PAPER};
  --gc-surface: {SURFACE};
  --gc-line: {LINE};
  --gc-primary: {PRIMARY};
  --gc-shadow: 0 10px 28px rgba(20, 43, 41, .055);
}}

html, body, [class*="st-"], .stMarkdown {{ font-family: {FONT}; }}
.stApp, [data-testid="stAppViewContainer"] {{ background: var(--gc-paper); color: var(--gc-ink); }}
[data-testid="stHeader"] {{ background: rgba(243, 247, 245, .88); }}
[data-testid="stToolbar"] {{ right: 1.25rem; }}
.block-container {{ max-width: 1480px; padding-top: 2rem; padding-bottom: 3.8rem; }}

/* Navigation rail */
[data-testid="stSidebar"] {{
  background: linear-gradient(180deg, #102D29 0%, #173C35 55%, #1B473D 100%);
  border-right: 1px solid rgba(255,255,255,.07);
}}
[data-testid="stSidebar"] > div:first-child {{ background: transparent; }}
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] h1,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] h2,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] h3,
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] {{ color: #E5F0EC !important; }}
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] {{ color: #AFC5BC !important; }}
[data-testid="stSidebar"] hr {{ border-color: rgba(225,241,234,.17); }}
[data-testid="stSidebarNav"] {{ padding-top: .65rem; }}
[data-testid="stSidebarNav"] a,
[data-testid="stSidebar"] a[data-testid="stSidebarNavLink"] {{
  border-radius: 11px; margin: 3px 8px; padding: .55rem .7rem;
  color: #D8E8E1 !important; transition: background .18s ease, transform .18s ease;
}}
[data-testid="stSidebarNav"] a:hover,
[data-testid="stSidebar"] a[data-testid="stSidebarNavLink"]:hover {{
  background: rgba(255,255,255,.10) !important; transform: translateX(2px);
}}
[data-testid="stSidebarNav"] a[aria-current="page"],
[data-testid="stSidebar"] a[aria-current="page"] {{
  background: rgba(116, 197, 158, .19) !important; color: #FFFFFF !important;
  box-shadow: inset 3px 0 0 #78C99F;
}}
[data-testid="stSidebar"] [data-baseweb="select"] > div,
[data-testid="stSidebar"] [data-baseweb="input"] > div,
[data-testid="stSidebar"] [data-baseweb="textarea"] > div {{
  background: rgba(255,255,255,.96) !important; border: 1px solid #C9D8D1 !important; border-radius: 10px !important;
}}
[data-testid="stSidebar"] [data-baseweb="tag"] {{ background: #D9EEE4 !important; color: #174C3C !important; border-radius: 7px !important; }}
[data-testid="stSidebar"] [data-baseweb="tag"] span {{ color: #174C3C !important; }}
[data-testid="stSidebar"] [data-testid="stDateInput"] input {{ color: #173A33 !important; }}

/* Typography and page heading */
h1, h2, h3 {{ color: {INK}; font-weight: 680 !important; letter-spacing: -.035em; }}
h1 {{ font-size: clamp(2rem, 3vw, 2.65rem) !important; line-height: 1.06 !important; margin: .2rem 0 .45rem !important; }}
h2 {{ font-size: 1.38rem !important; margin-top: 1.1rem !important; }}
h3 {{ font-size: 1.08rem !important; }}
p {{ line-height: 1.68; }}
.gc-page-heading {{ margin: .2rem 0 1.5rem; }}
.gc-eyebrow {{ display: inline-flex; align-items: center; gap: .5rem; color: {PRIMARY}; font-size: .72rem;
  font-weight: 750; letter-spacing: .13em; text-transform: uppercase; margin-bottom: .65rem; }}
.gc-eyebrow-dot {{ width: 8px; height: 8px; border-radius: 50%; background: #50A77B; box-shadow: 0 0 0 4px rgba(80,167,123,.13); }}
.gc-sub {{ color: {MUTED}; font-size: 1rem; max-width: 900px; margin: .55rem 0 0; line-height: 1.55; }}
.gc-section-kicker {{ color: {PRIMARY}; font-size: .72rem; font-weight: 750; letter-spacing: .12em; text-transform: uppercase; }}

/* KPI cards */
.gc-card {{
  position: relative; overflow: hidden; background: {SURFACE}; border: 1px solid {LINE};
  border-radius: 17px; padding: 17px 19px 16px; min-height: 112px; height: 100%;
  box-shadow: var(--gc-shadow); transition: transform .18s ease, box-shadow .18s ease;
}}
.gc-card:before {{ content: ""; position: absolute; inset: 0 auto 0 0; width: 4px; background: {PRIMARY}; opacity: .9; }}
.gc-card:hover {{ transform: translateY(-2px); box-shadow: 0 14px 32px rgba(20,43,41,.09); }}
.gc-card .label {{ color: {MUTED}; font-size: .76rem; font-weight: 720; letter-spacing: .065em; text-transform: uppercase; margin-bottom: 7px; }}
.gc-card .value {{ color: {INK}; font-size: clamp(1.38rem, 2vw, 1.85rem); font-weight: 750; letter-spacing: -.035em;
  font-variant-numeric: tabular-nums; line-height: 1.15; overflow-wrap: anywhere; }}
.gc-card .sub {{ color: {MUTED}; font-size: .78rem; margin-top: 7px; line-height: 1.3; }}

/* Content surfaces and visual feedback */
[data-testid="stPlotlyChart"] {{ background: #FFFFFF; border: 1px solid {LINE}; border-radius: 17px; padding: 7px 8px 2px;
  box-shadow: 0 7px 22px rgba(20,43,41,.035); }}
[data-testid="stDataFrame"], [data-testid="stTable"] {{ background: #FFFFFF; border: 1px solid {LINE}; border-radius: 14px; overflow: hidden; }}
[data-testid="stExpander"] {{ background: rgba(255,255,255,.78); border: 1px solid {LINE}; border-radius: 13px; }}
[data-testid="stTabs"] [data-baseweb="tab-list"] {{ gap: .35rem; }}
[data-testid="stTabs"] [data-baseweb="tab"] {{ border-radius: 10px 10px 0 0; padding: .55rem .9rem; }}
[data-testid="stButton"] button, [data-testid="stDownloadButton"] button {{
  border-radius: 10px; border: 1px solid #BBD2C7; font-weight: 650; transition: all .18s ease;
}}
[data-testid="stButton"] button[kind="primary"] {{ background: {PRIMARY}; border-color: {PRIMARY}; color: white; }}
[data-testid="stButton"] button:hover, [data-testid="stDownloadButton"] button:hover {{ border-color: {PRIMARY}; color: {PRIMARY}; }}
[data-testid="stProgressBar"] > div > div {{ background: {PRIMARY}; }}
[data-testid="stAlert"] {{ border-radius: 13px; }}

.gc-banner {{ border: 1px solid #F0D9AF; border-left: 4px solid {WARN}; background: #FFF8EB;
  padding: .8rem 1rem; font-size: .84rem; color: #61491F; border-radius: 0 12px 12px 0; margin: 0 0 1.25rem; line-height: 1.55; }}
.gc-note {{ border: 1px solid #CBE4D7; border-left: 4px solid {PRIMARY}; background: #EDF7F1;
  padding: .8rem 1rem; font-size: .86rem; color: #214B3C; border-radius: 0 12px 12px 0; line-height: 1.55; }}
.gc-empty {{ border: 1px dashed #B9CEC4; background: rgba(255,255,255,.65); border-radius: 16px;
  padding: 2rem; text-align: center; color: {MUTED}; }}
.gc-overview-panel {{ background: #FFFFFF; border: 1px solid {LINE}; border-radius: 18px; padding: 20px 22px;
  box-shadow: var(--gc-shadow); height: 100%; }}
.gc-panel-title {{ color: {INK}; font-size: 1.04rem; font-weight: 750; margin: .25rem 0 .55rem; }}
.gc-panel-copy {{ color: {MUTED}; font-size: .91rem; line-height: 1.72; }}
.gc-step-row {{ display: flex; flex-wrap: wrap; align-items: center; gap: .45rem; margin-top: 1rem; }}
.gc-step {{ border: 1px solid #D5E5DC; background: #F2F8F4; color: #205541; border-radius: 999px;
  padding: .34rem .7rem; font-size: .72rem; font-weight: 750; letter-spacing: .04em; }}
.gc-step-arrow {{ color: #8AA49A; font-size: .8rem; }}
.gc-status-line {{ display: flex; align-items: center; gap: .5rem; color: #2D7656; font-size: .78rem; font-weight: 700; }}
.gc-status-dot {{ width: 8px; height: 8px; border-radius: 100%; background: #42A675; box-shadow: 0 0 0 4px rgba(66,166,117,.12); }}

@media (max-width: 900px) {{
  .block-container {{ padding-left: 1.1rem; padding-right: 1.1rem; }}
  .gc-card {{ min-height: 100px; padding: 14px 15px; }}
}}
</style>
"""
