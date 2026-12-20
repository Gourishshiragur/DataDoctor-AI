import streamlit as st


def render():
    # DATADOCTOR_GLASS_UI_V2
    from pathlib import Path
    _dd_css_file = Path(__file__).with_name('welcome_animations.css')
    if _dd_css_file.exists():
        st.markdown(
            '<style>' + _dd_css_file.read_text(encoding='utf-8-sig') + '</style>',
            unsafe_allow_html=True,
        )

    st.markdown("""
    <style>
    [data-testid="stSidebar"] {
        display: none !important;
    }

    .stApp {
        background:
            radial-gradient(ellipse at 15% 15%, rgba(45, 91, 190, .25), transparent 40%),
            radial-gradient(ellipse at 85% 75%, rgba(115, 65, 190, .20), transparent 40%),
            linear-gradient(135deg, #080e1d, #101a31 55%, #0b1020);
        color: #f4f7ff;
    }

    .block-container {
        max-width: 1250px;
        padding-top: 4rem;
        padding-bottom: 2rem;
    }

    .brand-pill {
        display: inline-block;
        padding: 9px 20px;
        border: 1px solid rgba(120, 160, 255, .35);
        border-radius: 30px;
        background: rgba(75, 115, 210, .12);
        color: #a9c6ff;
        font-size: 13px;
        font-weight: 800;
        letter-spacing: 3px;
        margin-bottom: 24px;
        box-shadow: 0 0 25px rgba(70, 120, 255, .12);
    }

    .hero-title {
        font-size: clamp(42px, 6vw, 68px);
        line-height: 1.08;
        font-weight: 850;
        letter-spacing: -2px;
        color: #ffffff;
        margin: 0;
    }

    .hero-title span {
        background: linear-gradient(90deg, #66a5ff, #b18aff);
        -webkit-background-clip: text;
        background-clip: text;
        color: transparent;
    }

    .hero-subtitle {
        color: #a9b8d3;
        font-size: 17px;
        line-height: 1.8;
        max-width: 680px;
        margin-top: 20px;
        margin-bottom: 45px;
    }

    .glass-card {
        min-height: 275px;
        padding: 30px 25px;
        border: 1px solid rgba(160, 185, 255, .18);
        border-radius: 22px;
        background: linear-gradient(
            145deg,
            rgba(255, 255, 255, .105),
            rgba(255, 255, 255, .025)
        );
        backdrop-filter: blur(24px);
        -webkit-backdrop-filter: blur(24px);
        box-shadow: 0 20px 55px rgba(0, 0, 0, .22);
        transition: transform .25s ease, border-color .25s ease,
                    box-shadow .25s ease;
    }

    .glass-card:hover {
        transform: translateY(-7px);
        border-color: rgba(120, 165, 255, .55);
        box-shadow: 0 25px 65px rgba(45, 100, 220, .16);
    }

    .card-icon {
        font-size: 34px;
        margin-bottom: 22px;
    }

    .card-title {
        color: #ffffff;
        font-size: 23px;
        font-weight: 750;
        margin-bottom: 13px;
    }

    .card-description {
        color: #b2bfd7;
        font-size: 14px;
        line-height: 1.8;
        min-height: 75px;
    }

    .card-tag {
        display: inline-block;
        margin-top: 20px;
        color: #8fb8ff;
        font-size: 10px;
        font-weight: 800;
        letter-spacing: 1.5px;
    }

    div.st-key-welcome_demo button,
    div.st-key-welcome_free button,
    div.st-key-welcome_enterprise button {
        border: 1px solid rgba(130, 165, 255, .3);
        border-radius: 12px;
        min-height: 49px;
        color: white;
        font-weight: 700;
        background: linear-gradient(100deg, #2868d9, #7651d5);
        box-shadow: 0 8px 25px rgba(65, 95, 210, .22);
        transition: all .2s ease;
    }

    div.st-key-welcome_demo button:hover,
    div.st-key-welcome_free button:hover,
    div.st-key-welcome_enterprise button:hover {
        border-color: #a9c6ff;
        box-shadow: 0 10px 30px rgba(80, 120, 255, .35);
        transform: translateY(-2px);
        color: white;
    }

    .welcome-footer {
        text-align: center;
        margin-top: 65px;
        color: #7183a4;
        font-size: 10px;
        font-weight: 700;
        letter-spacing: 2px;
    }

    @media (max-width: 700px) {
        .block-container {
            padding-top: 2rem;
        }
        .glass-card {
            min-height: auto;
            margin-bottom: 15px;
        }
    }
    </style>
    """, unsafe_allow_html=True)

    st.markdown(
        '<div class="brand-pill">DATADOCTORAI</div>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<h1 class="hero-title">Your Data.<br>'
        '<span>Under Control.</span></h1>',
        unsafe_allow_html=True
    )

    st.markdown(
        '<div class="hero-subtitle">'
        'An intelligent data operations platform to monitor pipelines, '
        'investigate issues, and build confidence in your data. '
        'Choose how you want to get started.'
        '</div>',
        unsafe_allow_html=True
    )

    col1, col2, col3 = st.columns(3, gap="large")

    with col1:
        st.markdown("""
        <div class="glass-card demo">
            <div class="card-icon">⚡</div>
            <div class="card-title">Explore Demo</div>
            <div class="card-description">
                Experience DataDoctorAI immediately.
                Explore the platform without connecting an account.
            </div>
            <span class="card-tag">INSTANT ACCESS · NO LOGIN</span>
        </div>
        """, unsafe_allow_html=True)

        if st.button("Explore Demo →", key="welcome_demo",
                     use_container_width=True):
            st.session_state["dd_welcome_action"] = "demo"
            st.rerun()

    with col2:
        st.markdown("""
        <div class="glass-card free">
            <div class="card-icon">☁️</div>
            <div class="card-title">Databricks Free Edition</div>
            <div class="card-description">
                Connect your own Databricks Free Edition workspace.
                Configure your credentials and explore your data pipelines.
            </div>
            <span class="card-tag">YOUR WORKSPACE · FREE TIER</span>
        </div>
        """, unsafe_allow_html=True)

        if st.button("Connect Free Edition →", key="welcome_free",
                     use_container_width=True):
            st.session_state["dd_welcome_action"] = "free"
            st.rerun()

    with col3:
        st.markdown("""
        <div class="glass-card enterprise">
            <div class="card-icon">🏢</div>
            <div class="card-title">Enterprise</div>
            <div class="card-description">
                Connect your organization's Databricks environment
                for production workloads and enterprise data operations.
            </div>
            <span class="card-tag">BUSINESS · PRODUCTION</span>
        </div>
        """, unsafe_allow_html=True)

        if st.button("Enterprise Access →", key="welcome_enterprise",
                     use_container_width=True):
            st.session_state["dd_welcome_action"] = "enterprise"
            st.rerun()

    st.markdown(
        '<div class="welcome-footer">'
        'INTELLIGENT PIPELINES &nbsp; · &nbsp; TRUSTED DATA '
        '&nbsp; · &nbsp; AI-POWERED INSIGHTS'
        '</div>',
        unsafe_allow_html=True
    )
