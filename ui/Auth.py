import hashlib
import hmac
import os
import secrets
import sqlite3
from pathlib import Path

import streamlit as st
import streamlit.components.v1 as components
DB_PATH = Path(__file__).resolve().parents[1] / "database" / "users.db"


def _db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    return conn


def _hash_password(password, salt=None):
    salt = salt or secrets.token_bytes(16)
    hashed = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, 310000
    )
    return salt.hex() + ":" + hashed.hex()


def _verify_password(password, stored):
    try:
        salt_hex, expected = stored.split(":")
        actual = _hash_password(password, bytes.fromhex(salt_hex)).split(":")[1]
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False



def _field(obj, name, default=None):
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _supabase_client():
    """Create one Supabase client per Streamlit browser session."""
    existing = st.session_state.get("_dd_supabase_client")
    if existing is not None:
        return existing

    try:
        config = st.secrets.get("supabase", {})
    except Exception:
        config = {}

    url = config.get("url") or os.environ.get("SUPABASE_URL")
    key = (
        config.get("key")
        or config.get("publishable_key")
        or config.get("anon_key")
        or os.environ.get("SUPABASE_PUBLISHABLE_KEY")
        or os.environ.get("SUPABASE_ANON_KEY")
    )

    if not url and not key:
        return None
    if not url or not key:
        raise RuntimeError("Supabase URL or Publishable Key is missing.")

    from supabase import create_client

    client = create_client(url, key)
    st.session_state["_dd_supabase_client"] = client
    return client


def _activate_cloud_user(user, session):
    if not user or not session:
        raise RuntimeError("Authentication did not return a valid session.")

    st.session_state["dd_user"] = _field(user, "email", "")
    st.session_state["dd_user_id"] = str(_field(user, "id", ""))
    st.session_state["dd_authenticated"] = True
    st.session_state["dd_auth_provider"] = "supabase"


def _complete_supabase_login(client, response):
    user = _field(response, "user")
    session = _field(response, "session")
    _activate_cloud_user(user, session)
    st.session_state["dd_auth_success"] = True
    st.rerun()


def handle_auth_callback():
    """Process Supabase email confirmation and password recovery links."""
    token_hash = st.query_params.get("token_hash")
    auth_type = st.query_params.get("type")

    if not token_hash or auth_type not in ("email", "recovery"):
        return None

    try:
        client = _supabase_client()
        if client is None:
            raise RuntimeError("Supabase is not configured.")

        response = client.auth.verify_otp({
            "token_hash": token_hash,
            "type": auth_type,
        })

        user = _field(response, "user")
        session = _field(response, "session")

        if not user or not session:
            raise RuntimeError("Authentication session was not created.")

        if auth_type == "email":
            _activate_cloud_user(user, session)
            st.session_state["dd_auth_success"] = True
            st.session_state["dd_auth_notice"] = (
                "Your email has been verified successfully."
            )

        elif auth_type == "recovery":
            st.session_state["dd_password_reset_email"] = (
                _field(user, "email", "") or ""
            )
            st.session_state["dd_password_reset_pending"] = True
            st.session_state["dd_password_reset_verified"] = True
            st.session_state["dd_auth_mode"] = "Forgot Password"

        st.query_params.clear()
        return auth_type

    except Exception:
        st.query_params.clear()
        st.session_state["dd_auth_callback_error"] = (
            "This authentication link is invalid, expired, or already used. "
            "Please request a new email."
        )
        return "error"


def logout():
    client = st.session_state.get("_dd_supabase_client")

    if client and st.session_state.get("dd_auth_provider") == "supabase":
        try:
            client.auth.sign_out()
        except Exception:
            pass

    for key in (
        "dd_user", "dd_user_id", "dd_authenticated",
        "dd_auth_provider", "dd_auth_success",
        "dd_password_reset_email", "dd_password_reset_pending",
        "dd_pending_signup_email", "_dd_supabase_client",
    ):
        st.session_state.pop(key, None)

    st.rerun()




def render():
    st.markdown("""
    <style>
    [data-testid="stSidebar"] {display:none!important;}
    header[data-testid="stHeader"] {background:transparent;}
    .stApp {
        background:
          radial-gradient(ellipse at 12% 20%,rgba(30,110,230,.24),transparent 42%),
          radial-gradient(ellipse at 85% 75%,rgba(125,65,220,.20),transparent 42%),
          linear-gradient(125deg,#070d1b,#101b32 55%,#090f20);
        color:#f4f7ff;
    }
    .block-container {
        max-width:1450px!important;
        padding:2rem 3rem!important;
    }
    .auth-brand {
        color:#a9c6ff;font-size:12px;font-weight:850;
        letter-spacing:4px;margin-bottom:25px;
    }
    .auth-headline {
        font-size:clamp(34px,4vw,53px);
        line-height:1.12;font-weight:900;color:white;
        letter-spacing:-1.8px;margin-bottom:17px;
    }
    .auth-headline span {
        background:linear-gradient(90deg,#60d5ff,#a78bfa);
        -webkit-background-clip:text;background-clip:text;
        color:transparent;
    }
    .auth-description {
        color:#aabbd5;font-size:15px;line-height:1.8;
        max-width:510px;margin-bottom:20px;
    }
    .factory {
        max-width:590px;position:relative;overflow:hidden;
        border:1px solid rgba(140,180,255,.2);
        border-radius:25px;padding:18px;
        background:linear-gradient(145deg,rgba(255,255,255,.10),
                   rgba(255,255,255,.025));
        box-shadow:0 25px 70px rgba(0,0,0,.28);
        backdrop-filter:blur(20px);
    }
    .factory svg {width:100%;height:auto;display:block}
    .robot-body {animation:robotBob 2.2s ease-in-out infinite}
    .robot-arm-left {transform-origin:238px 205px;animation:robotWave 1.8s ease-in-out infinite}
    .robot-arm-right {transform-origin:350px 205px;animation:robotWave 1.8s ease-in-out infinite reverse}
    .robot-eyes {animation:blink 4s infinite}
    .data-box {animation:moveBox 4s linear infinite}
    .data-box.second {animation-delay:2s}
    .spark {animation:sparkle 1.5s ease-in-out infinite}
    .spark.two {animation-delay:.6s}
    .dashboard-bar {transform-box:fill-box;transform-origin:bottom;animation:barGrow 2s ease-in-out infinite alternate}
    .dashboard-bar.two {animation-delay:.3s}
    .dashboard-bar.three {animation-delay:.6s}
    @keyframes robotBob {50%{transform:translateY(-7px)}}
    @keyframes robotWave {0%,100%{transform:rotate(0)}50%{transform:rotate(-13deg)}}
    @keyframes blink {0%,44%,48%,100%{transform:scaleY(1)}46%{transform:scaleY(.08)}}
    @keyframes moveBox {from{transform:translateX(0)}to{transform:translateX(180px)}}
    @keyframes sparkle {0%,100%{opacity:.2;transform:scale(.7)}50%{opacity:1;transform:scale(1.3)}}
    @keyframes barGrow {from{transform:scaleY(.55)}to{transform:scaleY(1)}}

    .factory-caption {
        color:#a9bfdf;text-align:center;font-size:11px;
        letter-spacing:2px;margin-top:8px;
    }
    .st-key-dd_auth_card {
        max-width:440px!important;
        margin:75px auto 0!important;
        padding:30px!important;
        border:1px solid rgba(160,190,255,.25)!important;
        border-radius:25px!important;
        background:linear-gradient(145deg,rgba(255,255,255,.13),
                   rgba(255,255,255,.045))!important;
        box-shadow:0 25px 75px rgba(0,0,0,.38),
                   inset 0 1px rgba(255,255,255,.08)!important;
        backdrop-filter:blur(25px)!important;
        animation:cardEnter .7s ease both;
    }
    @keyframes cardEnter {
        from{opacity:0;transform:translateY(18px)}
        to{opacity:1;transform:translateY(0)}
    }
    .auth-card-title {
        font-size:30px;font-weight:850;color:var(--dd-text,#f4f7ff)!important;
        letter-spacing:-.8px;margin:0 0 7px;
    }
    .auth-card-subtitle {
        color:var(--dd-text,#aabbd5)!important;font-size:13px;margin-bottom:22px;opacity:.82;
    }
    [data-testid="stTextInput"] label {color:var(--dd-text,#d4e1f5)!important}
    [data-testid="stTextInput"] input {
        background:var(--dd-surface,#ffffff)!important;
        border:1px solid var(--dd-border,#D9E2EF)!important;
        border-radius:11px!important;
        color:var(--dd-text,#172033)!important;
        -webkit-text-fill-color:var(--dd-text,#172033)!important;
        min-height:44px;
    }
    .st-key-dd_auth_card div.stButton > button {
        width:100%!important;border-radius:11px!important;
        min-height:45px!important;font-weight:750!important;
        color:white!important;
        background:linear-gradient(100deg,#2868d9,#7651d5)!important;
        border:1px solid rgba(130,165,255,.4)!important;
        transition:all .2s ease!important;
    }
    .st-key-dd_auth_card div.stButton > button:hover {
        box-shadow:0 8px 28px rgba(80,120,255,.4)!important;
        transform:translateY(-2px);
    }
    .st-key-dd_auth_card div.stButton:last-of-type > button {
        background:rgba(255,255,255,.07)!important;
        border:1px solid rgba(160,185,255,.22)!important;
    }
    .auth-footnote {
        color:#91a6c6;text-align:center;font-size:12px;
        margin-top:17px;
    }
    @media(max-width:850px) {
        .block-container{padding:1rem!important}
        .st-key-dd_auth_card{margin:15px auto!important;padding:22px!important}
        .auth-headline{font-size:36px}
        .factory{padding:10px}
    }
    </style>
    """, unsafe_allow_html=True)

    try:
        supabase_client = _supabase_client()
        supabase_error = None
    except Exception as exc:
        supabase_client = None
        supabase_error = str(exc)

    left, right = st.columns([1.15, 0.85], gap="large")

    with left:
        import base64
        _scene_html = Path(__file__).with_name("login_3d_scene.html").read_text(encoding="utf-8")
        _model_b64 = base64.b64encode((Path(__file__).parent / "assets" / "scientist.glb").read_bytes()).decode("ascii")
        components.html(_scene_html.replace("__MODEL_DATA__", _model_b64), height=720, scrolling=False)

    with right:
        with st.container(key="dd_auth_card"):
            if st.session_state.get("dd_authenticated"):
                st.markdown(
                    '<div class="auth-card-title">Welcome back</div>',
                    unsafe_allow_html=True
                )
                st.markdown(
                    f'<div class="auth-card-subtitle">'
                    f'{st.session_state.get("dd_user", "")}</div>',
                    unsafe_allow_html=True
                )
                if st.button("Continue", key="dd_auth_continue",
                             use_container_width=True):
                    target = st.session_state.get("dd_auth_target")
                    if target not in ("free", "enterprise"):
                        target = "free"
                        st.session_state["dd_auth_target"] = target

                    st.session_state["dd_auth_success"] = True
                    st.rerun()
                if st.button("Logout", key="dd_auth_logout",
                             use_container_width=True):
                    logout()
                return

            mode = st.session_state.get("dd_auth_mode", "Login")

            if supabase_error:
                st.error("Cloud authentication configuration error: " + supabase_error)
                return

            callback_error = st.session_state.pop(
                "dd_auth_callback_error", None
            )
            if callback_error:
                st.error(callback_error)

            if supabase_client is not None:
                st.caption("Secure cloud account authentication")

            if mode == "Verify Email":
                notice = st.session_state.pop("dd_auth_notice", None)
                if notice:
                    st.success(notice)
                email = st.session_state.get("dd_pending_signup_email", "")

                st.markdown(
                    '<div class="auth-card-title">Verify your email</div>'
                    '<div class="auth-card-subtitle">Enter the verification code sent to your inbox.</div>',
                    unsafe_allow_html=True
                )

                code = st.text_input("Email verification code", key="dd_signup_code").strip()

                if st.button("Verify & Continue", key="dd_verify_signup", use_container_width=True):
                    if not code:
                        st.error("Enter the verification code.")
                    else:
                        try:
                            response = supabase_client.auth.verify_otp({
                                "email": email,
                                "token": code,
                                "type": "email",
                            })
                            _complete_supabase_login(supabase_client, response)
                        except Exception:
                            st.error("Verification failed. Check the code or request a new one.")

                if st.button("Resend verification code", key="dd_resend_signup", use_container_width=True):
                    try:
                        supabase_client.auth.resend({
                            "type": "signup",
                            "email": email,
                        })
                        st.success("A new verification email has been requested.")
                    except Exception:
                        st.error("Unable to resend the code. Please try again later.")

                if st.button("Back to Login", key="dd_verify_back", use_container_width=True):
                    st.session_state["dd_auth_mode"] = "Login"
                    st.rerun()

            elif mode == "Forgot Password":
                st.markdown(
                    '<div class="auth-card-title">Reset password</div>'
                    '<div class="auth-card-subtitle">Recover access to your account.</div>',
                    unsafe_allow_html=True
                )

                reset_email = st.text_input("Email address", key="dd_reset_email").strip().lower()

                if not st.session_state.get("dd_password_reset_pending"):
                    if st.button("Send recovery code", key="dd_send_recovery", use_container_width=True):
                        if not reset_email or "@" not in reset_email:
                            st.error("Enter a valid email address.")
                        elif supabase_client is None:
                            st.error("Password recovery requires the Supabase cloud account.")
                        else:
                            try:
                                supabase_client.auth.reset_password_for_email(reset_email)
                                st.session_state["dd_password_reset_email"] = reset_email
                                st.session_state["dd_password_reset_pending"] = True
                                st.success("Check your email for the recovery code.")
                                st.rerun()
                            except Exception:
                                st.error("Unable to request recovery. Please try again later.")
                else:
                    email = st.session_state.get("dd_password_reset_email", "")

                    if st.session_state.get("dd_password_reset_verified"):
                        st.success("Recovery link verified. Set your new password below.")

                        new_password = st.text_input(
                            "New password",
                            type="password",
                            key="dd_new_password_link"
                        )
                        confirm_password = st.text_input(
                            "Confirm new password",
                            type="password",
                            key="dd_confirm_new_password_link"
                        )

                        if st.button(
                            "Update Password",
                            key="dd_update_password_link",
                            use_container_width=True
                        ):
                            if len(new_password) < 8:
                                st.error("Password must contain at least 8 characters.")
                            elif new_password != confirm_password:
                                st.error("Passwords do not match.")
                            elif supabase_client is None:
                                st.error("Supabase connection is unavailable.")
                            else:
                                try:
                                    supabase_client.auth.update_user({
                                        "password": new_password
                                    })

                                    try:
                                        supabase_client.auth.sign_out()
                                    except Exception:
                                        pass

                                    for key in (
                                        "dd_password_reset_pending",
                                        "dd_password_reset_email",
                                        "dd_password_reset_verified",
                                        "dd_recovery_code",
                                        "dd_new_password_link",
                                        "dd_confirm_new_password_link",
                                    ):
                                        st.session_state.pop(key, None)

                                    st.session_state["dd_auth_mode"] = "Login"
                                    st.session_state["dd_auth_notice"] = (
                                        "Your password has been updated successfully. Please log in."
                                    )
                                    st.rerun()

                                except Exception as exc:
                                    st.error("Password update failed. Please try again.")

                    else:
                        st.caption("Recovery code sent to " + email)

                        recovery_code = st.text_input(
                            "Recovery code",
                            key="dd_recovery_code"
                        ).strip()
                        new_password = st.text_input(
                            "New password",
                            type="password",
                            key="dd_new_password"
                        )
                        confirm_password = st.text_input(
                            "Confirm new password",
                            type="password",
                            key="dd_confirm_new_password"
                        )

                        if st.button(
                            "Verify & Update Password",
                            key="dd_update_password",
                            use_container_width=True
                        ):
                            if len(new_password) < 8:
                                st.error("Password must contain at least 8 characters.")
                            elif new_password != confirm_password:
                                st.error("Passwords do not match.")
                            elif not recovery_code:
                                st.error("Enter the recovery code.")
                            else:
                                try:
                                    response = supabase_client.auth.verify_otp({
                                        "email": email,
                                        "token": recovery_code,
                                        "type": "recovery",
                                    })
                                    session = _field(response, "session")
                                    if not session:
                                        raise RuntimeError("Recovery session was not created.")

                                    supabase_client.auth.update_user({
                                        "password": new_password
                                    })

                                    st.session_state.pop("dd_password_reset_pending", None)
                                    st.session_state.pop("dd_password_reset_email", None)
                                    st.session_state.pop("dd_password_reset_verified", None)

                                    try:
                                        supabase_client.auth.sign_out()
                                    except Exception:
                                        pass

                                    st.session_state["dd_auth_mode"] = "Login"
                                    st.session_state["dd_auth_notice"] = (
                                        "Your password has been updated successfully. Please log in."
                                    )
                                    st.rerun()

                                except Exception:
                                    st.error("Password recovery failed. Check the code and try again.")

                if st.button("Back to Login", key="dd_recovery_back", use_container_width=True):
                    st.session_state["dd_auth_mode"] = "Login"
                    st.session_state.pop("dd_password_reset_pending", None)
                    st.rerun()

            else:
                heading = "Create your account" if mode == "Create Account" else "Sign in to DataDoctorAI"
                subtitle = (
                    "Create your free DataDoctorAI account"
                    if mode == "Create Account"
                    else "Sign in to access your workspace"
                )

                st.markdown(
                    f'<div class="auth-card-title">{heading}</div>'
                    f'<div class="auth-card-subtitle">{subtitle}</div>',
                    unsafe_allow_html=True
                )

                email = st.text_input("Email address", key="dd_auth_email").strip().lower()
                password = st.text_input("Password", type="password", key="dd_auth_password")

                confirm = ""
                if mode == "Create Account":
                    confirm = st.text_input(
                        "Confirm password", type="password",
                        key="dd_auth_confirm"
                    )

                submit_label = "Register" if mode == "Create Account" else "Login"
                if st.button(submit_label, key="dd_auth_submit", use_container_width=True):
                    if not email or "@" not in email:
                        st.error("Enter a valid email address.")
                        return

                    if len(password) < 8:
                        st.error("Password must contain at least 8 characters.")
                        return

                    if mode == "Create Account" and password != confirm:
                        st.error("Passwords do not match.")
                        return

                    if supabase_client is not None:
                        try:
                            if mode == "Create Account":
                                response = supabase_client.auth.sign_up({"email": email, "password": password, "options": {"email_redirect_to": os.environ.get("DD_APP_URL", "https://datadoctor-ai-es8btd2jkrgyjgnczryk4w.streamlit.app/login")}})

                                user = _field(response, "user")
                                session = _field(response, "session")

                                if not user:
                                    raise RuntimeError("Supabase did not return a user.")

                                if session:
                                    _complete_supabase_login(supabase_client, response)
                                else:
                                    st.session_state["dd_pending_signup_email"] = email
                                    st.session_state["dd_auth_mode"] = "Verify Email"
                                    st.session_state["dd_auth_notice"] = (
                                        "Account created! Check your email for the verification link "
                                        "or enter the verification code."
                                    )
                                    st.rerun()

                            else:
                                response = supabase_client.auth.sign_in_with_password({
                                    "email": email,
                                    "password": password,
                                })
                                _complete_supabase_login(supabase_client, response)

                        except Exception as exc:
                            st.error(
                                "Authentication failed. Check your details, "
                                "email verification and Supabase settings. "
                                + str(exc)
                            )
                    else:
                        # Keep SQLite available for local-only development.
                        if mode == "Create Account":
                            try:
                                with _db() as conn:
                                    conn.execute(
                                        "INSERT INTO users (email,password_hash) VALUES (?,?)",
                                        (email, _hash_password(password))
                                    )
                                st.success("Local account created. You can now log in.")
                                st.session_state["dd_auth_mode"] = "Login"
                                st.rerun()
                            except sqlite3.IntegrityError:
                                st.error("An account with this email already exists.")
                        else:
                            with _db() as conn:
                                row = conn.execute(
                                    "SELECT password_hash FROM users WHERE email=?",
                                    (email,)
                                ).fetchone()

                            if row and _verify_password(password, row[0]):
                                st.session_state["dd_user"] = email
                                st.session_state["dd_authenticated"] = True
                                st.session_state["dd_auth_provider"] = "local"
                                st.session_state["dd_auth_success"] = True
                                st.rerun()
                            else:
                                st.error("Incorrect email or password.")

                if mode == "Login":
                    col_register, col_forgot = st.columns(2)

                    with col_register:
                        if st.button("Create Account", key="dd_auth_switch_register", use_container_width=True):
                            st.session_state["dd_auth_mode"] = "Create Account"
                            st.rerun()

                    with col_forgot:
                        if st.button("Forgot Password?", key="dd_auth_forgot", use_container_width=True):
                            st.session_state["dd_auth_mode"] = "Forgot Password"
                            st.rerun()
                else:
                    if st.button("Back to Login", key="dd_auth_switch_login", use_container_width=True):
                        st.session_state["dd_auth_mode"] = "Login"
                        st.rerun()

            st.markdown(
                '<div class="auth-footnote">'
                'Explore Demo remains available without an account.'
                '</div>',
                unsafe_allow_html=True
            )

            if st.button("Explore Demo ?", key="dd_auth_explore_demo", use_container_width=True):
                st.session_state["dd_welcome_action"] = "demo"
                st.rerun()









