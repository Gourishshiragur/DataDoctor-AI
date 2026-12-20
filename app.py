"""
app.py â€” DataDoctorAI entry point.

Sets up global page config, shared session state, and the sidebar navigation across
all pages (Dashboard, Pipeline Studio, Business AI, Monitor, Replay, Settings, About).

Run with:  streamlit run app.py
"""
import streamlit as st

import textwrap

from config.demo import DEMO_MODE_NOTICE
from config.settings import current_mode, get_feature_flags, load_settings, save_settings
from storage.router import describe_configuration
from ui import About, Auth, BusinessAI, Dashboard, Monitor, PipelineStudio, Replay, Settings, Welcome, live_status_server


def _inject_global_theme(theme="dark"):
    light = str(theme).lower() == "light"

    if light:
        bg, surface, text, muted = "#F4F7FB", "#FFFFFF", "#172033", "#5B667A"
        border, accent = "#D9E2EF", "#2563EB"
        success, warning, danger, ai = "#15803D", "#A16207", "#B91C1C", "#7E22CE"
    else:
        bg, surface, text, muted = "#0B1220", "#111C2E", "#E5EDF7", "#9AAAC0"
        border, accent = "#29394F", "#60A5FA"
        success, warning, danger, ai = "#22C55E", "#F59E0B", "#F87171", "#C084FC"

    css = """
    :root {
        color-scheme: __SCHEME__;
        --dd-bg: __BG__;
        --dd-surface: __SURFACE__;
        --dd-text: __TEXT__;
        --dd-muted: __MUTED__;
        --dd-border: __BORDER__;
        --dd-accent: __ACCENT__;
        --dd-success: __SUCCESS__;
        --dd-warning: __WARNING__;
        --dd-danger: __DANGER__;
        --dd-ai: __AI__;
    }

    .stApp, [data-testid="stAppViewContainer"] {
        background: var(--dd-bg) !important;
        color: var(--dd-text) !important;
        font-family: "Segoe UI", sans-serif;
    }

    [data-testid="stSidebar"] {
        background: var(--dd-surface) !important;
        border-right: 1px solid var(--dd-border);
    }

    /* Modern buttons: styling only, preserve native dimensions and position */
    .stButton > button,
    .stDownloadButton > button {
        border-radius: 10px !important;
        font-weight: 650 !important;
        transition: background-color .18s ease, box-shadow .18s ease,
                    border-color .18s ease !important;
        box-shadow: 0 2px 7px rgba(0,0,0,.12) !important;
    }

    .stButton > button:hover,
    .stDownloadButton > button:hover {
        border-color: var(--dd-accent) !important;
        box-shadow: 0 4px 12px rgba(37,99,235,.20) !important;
    }

    /* Modern appearance selector */
    [data-testid="stSegmentedControl"] {
        border-radius: 12px !important;
        padding: 4px !important;
        border: 1px solid var(--dd-border) !important;
        background: var(--dd-surface) !important;
    }

    [data-testid="stSegmentedControl"] button {
        border-radius: 9px !important;
        font-weight: 650 !important;
    }

    /* Upload button: colour only; never alter native layout or position */
    [data-testid="stFileUploader"] button {
        background-color: #0284C7 !important;
        color: #FFFFFF !important;
        -webkit-text-fill-color: #FFFFFF !important;
        border: 1px solid #38BDF8 !important;
        border-radius: 9px !important;
        font-weight: 700 !important;
        box-shadow: 0 2px 7px rgba(0,0,0,.12) !important;
    }

    [data-testid="stFileUploader"] button:hover {
        background-color: #0369A1 !important;
        border-color: #7DD3FC !important;
    }

    .stApp h1, .stApp h2, .stApp h3, .stApp h4 {
        color: var(--dd-text) !important;
        font-family: "Segoe UI", sans-serif !important;
        font-weight: 750 !important;
    }

    .stApp p, .stApp label, .stApp li {
        color: var(--dd-text);
    }

    [data-testid="stCaptionContainer"] {
        color: var(--dd-muted) !important;
    }

    [data-testid="stMetric"] {
        background: var(--dd-surface);
        border: 1px solid var(--dd-border);
        border-radius: 14px;
        padding: 14px;
    }

    [data-testid="stMetricLabel"],
    [data-testid="stMetricLabel"] p {
        color: var(--dd-muted) !important;
    }

    [data-testid="stMetricValue"],
    [data-testid="stMetricValue"] div,
    [data-testid="stMetricValue"] p {
        color: var(--dd-text) !important;
        -webkit-text-fill-color: var(--dd-text) !important;
    }

    .stTextInput input,
    .stTextArea textarea,
    .stNumberInput input,
    [data-baseweb="select"] *,
    [data-testid="stRadio"] label,
    [data-testid="stCheckbox"] label {
        color: var(--dd-text) !important;
        -webkit-text-fill-color: var(--dd-text) !important;
    }

    .stTextInput input::placeholder,
    .stTextArea textarea::placeholder {
        color: var(--dd-muted) !important;
        -webkit-text-fill-color: var(--dd-muted) !important;
    }

    [data-testid="stExpander"] {
        background: var(--dd-surface);
        border: 1px solid var(--dd-border);
        border-radius: 12px;
    }

    .stTextInput input, .stTextArea textarea,
    [data-baseweb="select"] > div {
        background: var(--dd-surface) !important;
        color: var(--dd-text) !important;
        border-color: var(--dd-border) !important;
    }

    .dd-status-success { color: var(--dd-success) !important; }
    .dd-status-warning { color: var(--dd-warning) !important; }
    .dd-status-danger { color: var(--dd-danger) !important; }
    .dd-status-ai { color: var(--dd-ai) !important; }

    /* Hide Streamlit toolbar: Fork, GitHub, menu, deploy, footer */
    [data-testid="stToolbarActions"],
    [data-testid="stAppDeployButton"],
    [data-testid="stStatusWidget"],
    [data-testid="stMainMenu"],
    [data-testid="stDecoration"],
    #MainMenu,
    footer {
        display: none !important;
        visibility: hidden !important;
    }
    /* Keep the header (it holds the sidebar open button) but make it invisible */
    [data-testid="stHeader"] {
        background: transparent !important;
        box-shadow: none !important;
    }

    @media (max-width: 640px) {
        .block-container,
        [data-testid="stMainBlockContainer"] {
            padding: 1.25rem 1rem 6rem 1rem !important;
        }
        .stApp h1, .dd-title, .dd-hero h1 {
            font-size: 2.2rem !important;
            line-height: 1.1 !important;
            letter-spacing: -0.02em !important;
        }
        .dd-subtitle, .dd-hero p {
            font-size: 1rem !important;
            line-height: 1.5 !important;
        }
        .dd-hero, .dd-panel {
            padding: 18px !important;
            border-radius: 16px !important;
        }
    }

    /* Hide Streamlit toolbar and hosting branding */
    [data-testid="stStatusWidget"],
    [data-testid="stToolbarActions"],
    [data-testid="stAppDeployButton"],
    .viewerBadge_container,
    .viewerBadge_link,
    [class*="viewerBadge"],
    [class*="viewerBadge_container"],
    [class*="viewerBadge_link"],
    footer {
        display: none !important;
        visibility: hidden !important;
        opacity: 0 !important;
    }

    /* Keep sidebar toggle visible */
    [data-testid="stExpandSidebarButton"],
    [data-testid="stSidebarCollapsedControl"],
    [data-testid="collapsedControl"] {
        display: flex !important;
        visibility: visible !important;
        opacity: 1 !important;
    }

    /* Keep header transparent */
    [data-testid="stHeader"] {
        background: transparent !important;
        box-shadow: none !important;
    }
    [data-testid="stExpandSidebarButton"],
    [data-testid="stSidebarCollapsedControl"],
    [data-testid="collapsedControl"] {
        visibility: visible !important;
    }

    /* Hide heading anchor-link icons */
    [data-testid="stHeaderActionElements"],
    [data-testid="stHeadingActionElements"],
    .stApp h1 a.anchor-link, .stApp h2 a.anchor-link, .stApp h3 a.anchor-link,
    .stApp h4 a.anchor-link, .stApp h5 a.anchor-link, .stApp h6 a.anchor-link,
    .stApp [data-testid="stHeading"] a[href^="#"] {
        display: none !important;
    }

    __LIGHT_OVERRIDES__
    """

    overrides = ""
    if light:
        overrides = """
        .dd-hero, .dd-kpi, .dd-panel, .flow, .flow-node {
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }
        .dd-title, .dd-section, .dd-panel-title, .flow-name {
            color: #172033 !important;
        }
        .dd-subtitle, .dd-kpi-label, .dd-kpi-meta, .flow-count {
            color: #5B667A !important;
        }
        
        /* Light-mode button colours: correct on initial render, not just hover. */
        .stButton > button,
        .stDownloadButton > button,
        [data-testid="stFormSubmitButton"] button {
            background: #EEF4FF !important;
            color: #172033 !important;
            border: 1px solid #C6D5EA !important;
            font-weight: 650 !important;
        }

        /* Primary buttons also remain light with black text. */
        .stButton > button[kind="primary"],
        .stButton > button[data-testid="stBaseButton-primary"],
        [data-testid="stFormSubmitButton"] button[kind="primary"] {
            background: #EEF4FF !important;
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
            border: 1px solid #AFC4E2 !important;
        }

        .stButton > button:not(:disabled):hover,
        .stDownloadButton > button:not(:disabled):hover,
        [data-testid="stFormSubmitButton"] button:not(:disabled):hover {
            background: #DCE9FF !important;
            color: #12336B !important;
            border-color: #2563EB !important;
            box-shadow: 0 4px 14px rgba(37,99,235,.20) !important;
        }

        .stButton > button[kind="primary"]:not(:disabled):hover,
        .stButton > button[data-testid="stBaseButton-primary"]:not(:disabled):hover {
            background: #DCE9FF !important;
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        .stButton > button:focus-visible,
        .stDownloadButton > button:focus-visible,
        [data-testid="stFormSubmitButton"] button:focus-visible {
            outline: 3px solid rgba(37,99,235,.35) !important;
            outline-offset: 2px !important;
        }

        .stButton > button:disabled,
        .stDownloadButton > button:disabled,
        [data-testid="stFormSubmitButton"] button:disabled {
            background: #E5EAF1 !important;
            color: #7B8798 !important;
            border-color: #D5DDE8 !important;
            box-shadow: none !important;
            opacity: .75;
        }

        /* Force readable black text on Light mode interactive components. */
        .stButton > button *,
        .stDownloadButton > button *,
        [data-testid="stFormSubmitButton"] button *,
        [data-testid="stTabs"] button,
        [data-testid="stExpander"] summary,
        [data-testid="stRadio"] label,
        [data-testid="stCheckbox"] label {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        [data-testid="stTabs"] button[aria-selected="true"] {
            color: #172033 !important;
            border-bottom-color: #2563EB !important;
        }

        /* Explicit readable text and numbers throughout Light mode */
        [data-testid="stAppViewContainer"],
        [data-testid="stAppViewContainer"] [data-testid="stMarkdownContainer"],
        [data-testid="stAppViewContainer"] [data-testid="stMetricValue"],
        [data-testid="stAppViewContainer"] [data-testid="stMetricValue"] *,
        [data-testid="stAppViewContainer"] [data-testid="stMetricLabel"] {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        [data-testid="stAppViewContainer"] [data-testid="stCaptionContainer"],
        [data-testid="stAppViewContainer"] [data-testid="stCaptionContainer"] * {
            color: #5B667A !important;
            -webkit-text-fill-color: #5B667A !important;
        }

        .stTextInput input,
        .stTextArea textarea,
        .stNumberInput input,
        [data-baseweb="select"] * {
            background-color: #FFFFFF !important;
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        /* Light mode: dropdown controls and popup options */
        [data-baseweb="select"] > div,
        [data-baseweb="select"] input,
        [data-baseweb="tag"],
        [data-baseweb="popover"],
        [data-baseweb="menu"],
        [role="listbox"],
        [role="option"] {
            background-color: #FFFFFF !important;
            color: #334155 !important;
            -webkit-text-fill-color: #334155 !important;
        }

        /* Light mode: force selected dropdown controls to light surfaces */
        [data-testid="stSelectbox"] [data-baseweb="select"] > div,
        [data-testid="stMultiSelect"] [data-baseweb="select"] > div,
        [data-baseweb="select"] [data-baseweb="control"],
        [data-baseweb="select"] [data-baseweb="value-container"] {
            background: #FFFFFF !important;
            background-color: #FFFFFF !important;
            border-color: #D9E2EF !important;
            color: #172033 !important;
            box-shadow: none !important;
        }

        [data-testid="stSelectbox"] [data-baseweb="single-value"],
        [data-testid="stMultiSelect"] [data-baseweb="tag"],
        [data-baseweb="select"] [data-baseweb="input"] input {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }
        [role="option"]:hover,
        [role="option"][aria-selected="true"] {
            background-color: #DBEAFE !important;
            color: #1E40AF !important;
            -webkit-text-fill-color: #1E40AF !important;
        }

        [data-baseweb="select"] svg {
            fill: #475569 !important;
        }
        /* Force actual Streamlit selection controls to Light mode */
        [data-testid="stSelectbox"],
        [data-testid="stMultiSelect"],
        [data-testid="stSelectbox"] [data-baseweb="select"],
        [data-testid="stMultiSelect"] [data-baseweb="select"],
        [data-baseweb="select"] > div {
            color-scheme: light !important;
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #CBD5E1 !important;
        }

        [data-baseweb="select"] > div > div,
        [data-baseweb="select"] [class*="singleValue"],
        [data-baseweb="select"] [class*="placeholder"],
        [data-baseweb="select"] [class*="value"],
        [data-testid="stSelectbox"] *,
        [data-testid="stMultiSelect"] * {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        [data-testid="stTextInput"] input,
        [data-testid="stTextArea"] textarea,
        [data-testid="stNumberInput"] input,
        [data-testid="stDateInput"] input,
        [data-testid="stTimeInput"] input {
            color-scheme: light !important;
            background: #FFFFFF !important;
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
            border-color: #CBD5E1 !important;
        }

        [data-testid="stNumberInput"],
        [data-testid="stDateInput"],
        [data-testid="stTimeInput"],
        [data-testid="stFileUploader"] section {
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }
        /* Dashboard: incident cards, charts and data containers */
        .incident-empty, .incident-ok,
        [data-testid="stPlotlyChart"],
        [data-testid="stVegaLiteChart"],
        [data-testid="stArrowVegaLiteChart"],
        [data-testid="stDataFrame"],
        [data-testid="stTable"] {
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }

        /* Business AI: hardcoded dark HTML cards */
        [style*="#10243b"],
        [style*="#142438"] {
            background: #FFFFFF !important;
            border-color: #D9E2EF !important;
        }

        [style*="color:#f1f6fc"],
        [style*="color:#edf4fa"],
        [style*="color:#b5c8d9"],
        [style*="color:#a9bacb"],
        [style*="color:#8da9c2"] {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }

        /* Pipeline Studio: stage icons */
        .dd-icon {
            background: #EEF4FF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }

        .dd-stage.complete .dd-icon {
            background: #DCFCE7 !important;
            color: #166534 !important;
        }

        .dd-stage.active .dd-icon {
            background: #DBEAFE !important;
            color: #1D4ED8 !important;
        }

        /* Live execution panels */
        .dd-live {
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
            box-shadow: 0 8px 24px rgba(15,23,42,.08) !important;
        }

        .dd-live .dd-metric {
            background: #EEF2F7 !important;
            color: #475569 !important;
        }

        .dd-live .dd-metric b {
            color: #172033 !important;
        }
        /* GLOBAL LIGHT MODE OVERRIDE - DEC 2026 */
        :root,
        html,
        body,
        [data-testid="stApp"],
        [data-testid="stAppViewContainer"],
        [data-testid="stMain"],
        [data-testid="stSidebar"] {
            color-scheme: light !important;
        }

        /* Actual selected dropdown control */
        [data-testid="stSelectbox"] [data-baseweb="select"] > div,
        [data-testid="stMultiSelect"] [data-baseweb="select"] > div,
        [data-testid="stSelectbox"] [data-baseweb="select"] > div > div,
        [data-testid="stMultiSelect"] [data-baseweb="select"] > div > div,
        [data-testid="stSelectbox"] [data-baseweb="select"] div,
        [data-testid="stMultiSelect"] [data-baseweb="select"] div {
            background-color: #FFFFFF !important;
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
            border-color: #D9E2EF !important;
            color-scheme: light !important;
        }

        [data-testid="stSelectbox"] [data-baseweb="select"] span,
        [data-testid="stMultiSelect"] [data-baseweb="select"] span {
            color: #172033 !important;
            -webkit-text-fill-color: #172033 !important;
        }


        /* Pipeline Studio light theme */
        .dd-shell {
            background: #FFFFFF !important;
            border: 1px solid #D9E2EF !important;
            box-shadow: 0 8px 24px rgba(15,23,42,.08) !important;
        }
        .dd-title, .dd-name, .dd-stage-name, .dd-stage-rows,
        .dd-live-title, .dd-metric b {
            color: #172033 !important;
        }
        .dd-subtitle, .dd-detail, .dd-footer, .dd-stage-message,
        .dd-stage-state, .dd-live-sub {
            color: #5B667A !important;
        }
        .dd-icon, .dd-stage, .dd-metric {
            background: #EEF2F7 !important;
            color: #334155 !important;
            border-color: #D9E2EF !important;
        }
        .dd-stage.complete .dd-icon {
            background: #DCFCE7 !important;
            color: #166534 !important;
        }
        .dd-stage.active .dd-icon {
            background: #DBEAFE !important;
            color: #1D4ED8 !important;
        }
        .dd-stage.complete {
            background: #F0FDF4 !important;
        }
        .dd-stage.active {
            background: #EFF6FF !important;
        }
        .dd-live {
            background: #FFFFFF !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }

        /* Light mode: convert known dark custom cards to light surfaces */
        [style*="#0B1220"], [style*="#0b1220"],
        [style*="#111C2E"], [style*="#111c2e"],
        [style*="#10243b"], [style*="#142438"],
        [style*="#172d43"], [style*="#34475b"],
        [style*="rgb(15, 23, 42)"],
        [style*="rgb(17, 28, 46)"],
        [style*="rgb(16, 36, 59)"],
        [style*="rgba(9, 18, 34"],
        [style*="rgba(9,18,34"],
        [style*="rgba(30,41,59"] {
            background: #FFFFFF !important;
            background-image: none !important;
            color: #172033 !important;
            border-color: #D9E2EF !important;
        }

        /* Readable text inside custom light-mode cards */
        [style*="#10243b"] *,
        [style*="#142438"] *,
        [style*="#172d43"] *,
        [style*="#111C2E"] *,
        [style*="#0B1220"] * {
            color: #172033 !important;
        }
"""



    values = {
        "__SCHEME__": "light" if light else "dark",
        "__BG__": bg,
        "__SURFACE__": surface,
        "__TEXT__": text,
        "__MUTED__": muted,
        "__BORDER__": border,
        "__ACCENT__": accent,
        "__SUCCESS__": success,
        "__WARNING__": warning,
        "__DANGER__": danger,
        "__AI__": ai,
        "__LIGHT_OVERRIDES__": overrides,
    }

    for key, value in values.items():
        css = css.replace(key, value)

    st.markdown(f"<style>{css}</style>", unsafe_allow_html=True)


st.set_page_config(
    page_title="DataDoctorAI",
    page_icon="ðŸ©º",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Start the browser-side live pipeline status server once.
try:
    live_status_server.start()
except OSError:
    pass

# ---- Shared session state ----
if "active_dataset" not in st.session_state:
    st.session_state.active_dataset = None
if "last_run_id" not in st.session_state:
    st.session_state.last_run_id = None
if "bronze_df" not in st.session_state:
    st.session_state.bronze_df = None
if "silver_result" not in st.session_state:
    st.session_state.silver_result = None
if "gold_result" not in st.session_state:
    st.session_state.gold_result = None

settings = load_settings()
mode = current_mode(settings)
features = get_feature_flags(settings)

# Each browser session has its own independent theme.
if "dd_theme" not in st.session_state:
    st.session_state["dd_theme"] = "dark"

theme = st.session_state["dd_theme"]
_inject_global_theme(theme)

monitor_page = st.Page(
    Monitor.render, title="Monitor", icon=":material/monitor:", url_path="monitor"
)

dashboard_page = st.Page(
    Dashboard.render, title="Dashboard",
    icon=":material/dashboard:", url_path="dashboard"
)
settings_page = st.Page(
    Settings.render, title="Settings",
    icon=":material/settings:", url_path="settings"
)
auth_page = st.Page(
    Auth.render, title="Login", icon=":material/lock:", url_path="login"
)

all_pages = [
    (None, st.Page(Welcome.render, title="Welcome", icon=":material/home:", url_path="welcome")),
    (None, auth_page),
    ("dashboard", dashboard_page),
    ("pipeline_builder", st.Page(PipelineStudio.render, title="Pipeline Studio", icon=":material/science:", url_path="pipeline-studio")),
    ("business_ai", st.Page(BusinessAI.render, title="Business AI", icon=":material/smart_toy:", url_path="business-ai")),
    ("pipeline_monitor", monitor_page),
    (None, st.Page(Replay.render, title="Replay", icon=":material/replay:", url_path="replay")),
    (None, settings_page),
    (None, st.Page(About.render, title="About", icon=":material/info:", url_path="about")),
]
# feature flag of None = always shown (Replay/Settings/About aren't gate-able â€” you
# always need Settings to turn features back on)
pages = [page for flag, page in all_pages if flag is None or features.get(flag, True)]

with st.sidebar:

    st.markdown("### Appearance")

    appearance_choice = st.segmented_control(
        "Choose appearance",
        options=["Dark", "Light"],
        default="Dark" if theme == "dark" else "Light",
        key="dd_sidebar_theme_choice",
        selection_mode="single",
        label_visibility="visible",
    )

    selected_theme = (
        appearance_choice.lower()
        if appearance_choice
        else theme
    )

    if selected_theme != theme:
        st.session_state["dd_theme"] = selected_theme

        st.rerun()

    st.caption("Application theme")
    st.divider()


    st.markdown("## ðŸ©º DataDoctorAI")

    mode_label = "ENTERPRISE" if mode == "enterprise" else "DEMO"
    mode_class = "enterprise" if mode == "enterprise" else "demo"

    cfg = describe_configuration(mode)
    dbx_ready = cfg["databricks_configured"]

    if dbx_ready:
        backend_label = "DATABRICKS"
        backend_detail = "Workspace connected"
        backend_class = "connected"
    else:
        backend_label = "DUCKDB"
        backend_detail = "Local fallback"
        backend_class = "local"

    st.html(
        textwrap.dedent(
            f"""
            <style>
        .dd-sidebar-card {{
            position: relative;
            overflow: hidden;
            margin: 8px 0 18px 0;
            padding: 16px;
            border-radius: 18px;
            border: 1px solid rgba(148,163,184,.18);
            background:
                radial-gradient(
                    circle at 90% 0%,
                    rgba(96,165,250,.14),
                    transparent 42%
                ),
                linear-gradient(
                    145deg,
                    rgba(15,23,42,.92),
                    rgba(30,41,59,.72)
                );
            box-shadow:
                0 12px 30px rgba(0,0,0,.20),
                inset 0 1px 0 rgba(255,255,255,.04);
        }}

        .dd-sidebar-top {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 13px;
        }}

        .dd-sidebar-mode {{
            display: inline-flex;
            align-items: center;
            gap: 7px;
            font-size: 11px;
            font-weight: 800;
            letter-spacing: .09em;
            color: #e2e8f0;
        }}

        .dd-sidebar-dot {{
            width: 8px;
            height: 8px;
            border-radius: 50%;
            display: inline-block;
            background: #fbbf24;
            box-shadow: 0 0 10px rgba(251,191,36,.55);
            animation: dd-sidebar-pulse 1.8s ease-in-out infinite;
        }}

        .dd-sidebar-mode.enterprise .dd-sidebar-dot {{
            background: #4ade80;
            box-shadow: 0 0 10px rgba(74,222,128,.55);
        }}

        .dd-sidebar-live {{
            font-size: 9px;
            font-weight: 800;
            letter-spacing: .08em;
            color: #64748b;
        }}

        .dd-sidebar-backend {{
            display: flex;
            align-items: center;
            gap: 10px;
            padding: 10px 11px;
            border-radius: 12px;
            background: rgba(15,23,42,.52);
            border: 1px solid rgba(148,163,184,.10);
        }}

        .dd-sidebar-backend-icon {{
            width: 30px;
            height: 30px;
            display: grid;
            place-items: center;
            border-radius: 9px;
            background: rgba(96,165,250,.10);
            font-size: 14px;
        }}

        .dd-sidebar-backend-name {{
            color: #e2e8f0;
            font-size: 11px;
            font-weight: 800;
            letter-spacing: .05em;
        }}

        .dd-sidebar-backend-detail {{
            color: #64748b;
            font-size: 9px;
            margin-top: 2px;
        }}

        .dd-sidebar-status {{
            margin-left: auto;
            width: 6px;
            height: 6px;
            border-radius: 50%;
            background: #4ade80;
            box-shadow: 0 0 8px rgba(74,222,128,.55);
        }}

        .dd-sidebar-status.local {{
            background: #60a5fa;
            box-shadow: 0 0 8px rgba(96,165,250,.55);
        }}

        .dd-sidebar-flow {{
            display: flex;
            align-items: center;
            gap: 5px;
            margin-top: 12px;
        }}

        .dd-sidebar-flow span {{
            height: 3px;
            flex: 1;
            border-radius: 10px;
            background: rgba(96,165,250,.18);
            overflow: hidden;
            position: relative;
        }}

        .dd-sidebar-flow span::after {{
            content: "";
            position: absolute;
            width: 35%;
            height: 100%;
            left: -40%;
            background: linear-gradient(
                90deg,
                transparent,
                rgba(96,165,250,.9),
                transparent
            );
            animation: dd-sidebar-flow 2.2s linear infinite;
        }}

        .dd-sidebar-flow span:nth-child(2)::after {{
            animation-delay: .45s;
        }}

        .dd-sidebar-flow span:nth-child(3)::after {{
            animation-delay: .9s;
        }}

        @keyframes dd-sidebar-pulse {{
            0%, 100% {{ transform: scale(.8); opacity: .65; }}
            50% {{ transform: scale(1.2); opacity: 1; }}
        }}

        @keyframes dd-sidebar-flow {{
            0% {{ left: -40%; }}
            100% {{ left: 110%; }}
        }}
        </style>

        <div class="dd-sidebar-card">
            <div class="dd-sidebar-top">
                <div class="dd-sidebar-mode {mode_class}">
                    <span class="dd-sidebar-dot"></span>
                    {mode_label} MODE
                </div>
                <div class="dd-sidebar-live">RUNTIME</div>
            </div>

            <div class="dd-sidebar-backend">
                <div class="dd-sidebar-backend-icon">
                    {"ðŸ§±" if dbx_ready else "ðŸ¦†"}
                </div>
                <div>
                    <div class="dd-sidebar-backend-name">
                        {backend_label}
                    </div>
                    <div class="dd-sidebar-backend-detail">
                        {backend_detail}
                    </div>
                </div>
                <span class="dd-sidebar-status {backend_class}"></span>
            </div>

            <div class="dd-sidebar-flow">
                <span></span>
                <span></span>
                <span></span>
            </div>
            </div>
            """
        ).strip(),
    )

    st.divider()


nav = st.navigation(pages, position="sidebar")

welcome_action = st.session_state.pop("dd_welcome_action", None)

if welcome_action == "demo":
    st.session_state["dd_auth_target"] = None
    st.switch_page(dashboard_page)
elif welcome_action in ("free", "enterprise"):
    st.session_state["dd_auth_target"] = welcome_action
    st.session_state["dd_auth_mode"] = "Login"
    st.switch_page(auth_page)

if st.session_state.pop("dd_auth_success", False):
    target = st.session_state.pop("dd_auth_target", None)
    if target in ("free", "enterprise"):
        st.session_state["dd_settings_mode_override"] = target
        st.switch_page(settings_page)

if st.session_state.pop("dd_navigate_to_monitor", False):
    st.switch_page(monitor_page)

nav.run()





