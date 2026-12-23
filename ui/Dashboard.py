"""DataDoctor AI — modern operational dashboard."""

import html
import time

import pandas as pd
import streamlit as st
from config.settings import current_mode, load_settings
from database import history
from storage import router as db
from pipeline import runtime_state
from ui import browser_live

# ---------------------------------------------------------------------------
# Page styling
# ---------------------------------------------------------------------------


def _inject_css():
    st.markdown(
        """
        <style>
        .dd-shell {
            padding: 0.2rem 0 1.5rem 0;
        }

        .dd-hero {
            border: 1px solid rgba(148,163,184,.18);
            border-radius: 22px;
            padding: 24px 26px;
            margin-bottom: 18px;
            background:
                radial-gradient(circle at 85% 15%, rgba(59,130,246,.14), transparent 30%),
                linear-gradient(135deg, rgba(15,23,42,.98), rgba(17,24,39,.96));
            box-shadow: 0 12px 40px rgba(0,0,0,.18);
        }

        .dd-eyebrow {
            color: #60a5fa;
            font-size: 12px;
            font-weight: 700;
            letter-spacing: .12em;
            text-transform: uppercase;
            margin-bottom: 6px;
        }

        .dd-title {
            color: #f8fafc;
            font-size: 30px;
            font-weight: 800;
            margin: 0;
        }

        .dd-subtitle {
            color: #94a3b8;
            font-size: 14px;
            margin-top: 7px;
        }

        .dd-mode {
            display: inline-flex;
            align-items: center;
            gap: 8px;
            margin-top: 16px;
            padding: 7px 12px;
            border-radius: 999px;
            background: rgba(255,255,255,.06);
            border: 1px solid rgba(255,255,255,.10);
            color: #cbd5e1;
            font-size: 12px;
            font-weight: 600;
        }

        .dd-dot {
            width: 8px;
            height: 8px;
            border-radius: 50%;
            display: inline-block;
            background: #22c55e;
            box-shadow: 0 0 12px rgba(34,197,94,.7);
        }

        .dd-dot.demo {
            background: #f59e0b;
            box-shadow: 0 0 12px rgba(245,158,11,.65);
        }

        .dd-kpi {
            min-height: 116px;
            border: 1px solid rgba(148,163,184,.17);
            border-radius: 18px;
            padding: 18px;
            background: linear-gradient(
                145deg,
                rgba(30,41,59,.82),
                rgba(15,23,42,.88)
            );
            box-shadow: 0 8px 25px rgba(0,0,0,.12);
        }

        .dd-kpi-label {
            color: #94a3b8;
            font-size: 12px;
            font-weight: 600;
            margin-bottom: 10px;
        }

        .dd-kpi-value {
            color: #f8fafc;
            font-size: 28px;
            font-weight: 800;
            line-height: 1;
        }

        .dd-kpi-meta {
            color: #64748b;
            font-size: 11px;
            margin-top: 10px;
        }

        .dd-section {
            color: #e2e8f0;
            font-size: 18px;
            font-weight: 750;
            margin: 24px 0 12px;
        }

        .flow {
            border: 1px solid rgba(148,163,184,.17);
            border-radius: 22px;
            padding: 22px 18px;
            background:
                radial-gradient(circle at 50% 0%, rgba(59,130,246,.08), transparent 45%),
                rgba(15,23,42,.78);
            overflow-x: auto;
        }

        .flow-row {
            display: flex;
            align-items: center;
            justify-content: center;
            min-width: 760px;
            gap: 0;
        }

        .incident-empty {
            color: #94a3b8;
            font-size: 13px;
            padding: 20px 0;
        }

        .incident-ok {
            display: flex;
            gap: 12px;
            align-items: center;
            color: #bbf7d0;
            font-size: 13px;
            padding: 20px 0;
        }

        .incident-icon {
            width: 36px;
            height: 36px;
            border-radius: 12px;
            display: grid;
            place-items: center;
            background: rgba(34,197,94,.10);
            border: 1px solid rgba(34,197,94,.18);
            font-size: 17px;
        }

        @media (max-width: 800px) {
            .dd-title { font-size: 24px; }
            .flow-row { justify-content: flex-start; }
        }
        
        /* DD_PREMIUM_GLASS_LAYER */
        .dd-hero {
            border: 1px solid rgba(151, 205, 239, .22);
            background:
                radial-gradient(circle at 82% 10%, rgba(56, 157, 220, .20), transparent 34%),
                linear-gradient(135deg, rgba(12, 29, 51, .80), rgba(14, 22, 42, .68));
            box-shadow: 0 18px 48px rgba(0, 0, 0, .22), inset 0 1px rgba(255,255,255,.07);
            backdrop-filter: blur(22px);
            -webkit-backdrop-filter: blur(22px);
        }
        .dd-kpi {
            position: relative;
            overflow: hidden;
            border: 1px solid rgba(143, 197, 232, .23);
            border-radius: 19px;
            background: linear-gradient(145deg, rgba(31, 57, 82, .68), rgba(9, 23, 43, .80));
            box-shadow: 0 14px 34px rgba(0,0,0,.19), inset 0 1px rgba(255,255,255,.075);
            backdrop-filter: blur(20px);
            -webkit-backdrop-filter: blur(20px);
            transition: border-color .22s ease, box-shadow .22s ease, transform .22s ease;
        }
        .dd-kpi::before {
            content: "";
            position: absolute;
            inset: 0 0 auto 0;
            height: 1px;
            background: linear-gradient(90deg, transparent, rgba(176,229,255,.55), transparent);
            pointer-events: none;
        }
        .dd-kpi-label { color: #a9c1d7; letter-spacing: .08em; }
        .dd-kpi-value { text-shadow: 0 0 20px rgba(87,184,240,.13); }
        .dd-kpi-meta { color: #819bb3; }
        .dd-section {
            color: #e7f4ff;
            letter-spacing: .015em;
            text-shadow: 0 2px 18px rgba(69,153,209,.12);
        }
        .flow {
            border: 1px solid rgba(138, 190, 226, .22);
            background:
                radial-gradient(ellipse at 50% 0%, rgba(55, 145, 206, .15), transparent 58%),
                linear-gradient(145deg, rgba(14, 31, 52, .74), rgba(7, 18, 35, .78));
            box-shadow: 0 16px 40px rgba(0,0,0,.16), inset 0 1px rgba(255,255,255,.055);
            backdrop-filter: blur(18px);
            -webkit-backdrop-filter: blur(18px);
        }
        .incident-empty, .incident-ok {
            border: 1px solid rgba(142, 190, 222, .15);
            border-radius: 15px;
            padding: 18px;
            background: rgba(9, 24, 43, .48);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
        }
        [data-testid="stPlotlyChart"],
        [data-testid="stVegaLiteChart"],
        [data-testid="stArrowVegaLiteChart"] {
            border: 1px solid rgba(141, 190, 222, .19);
            border-radius: 18px;
            padding: 7px;
            background: linear-gradient(145deg, rgba(16, 35, 57, .48), rgba(7, 19, 36, .48));
            box-shadow: 0 12px 30px rgba(0,0,0,.13), inset 0 1px rgba(255,255,255,.045);
            overflow: hidden;
        }
        [data-testid="stDataFrame"], [data-testid="stTable"] {
            border: 1px solid rgba(141, 190, 222, .18);
            border-radius: 16px;
            overflow: hidden;
            background: rgba(9, 23, 42, .46);
        }
        [data-testid="stMetric"] {
            border: 1px solid rgba(141, 190, 222, .18);
            border-radius: 16px;
            padding: 14px 16px;
            background: linear-gradient(145deg, rgba(24, 46, 69, .66), rgba(8, 21, 39, .72));
            box-shadow: inset 0 1px rgba(255,255,255,.055);
            backdrop-filter: blur(16px);
        }
        @media (hover: hover) and (pointer: fine) {
            .dd-kpi:hover {
                transform: translateY(-3px);
                border-color: rgba(112, 206, 255, .42);
                box-shadow: 0 20px 42px rgba(0,0,0,.23), 0 0 24px rgba(48,151,218,.10), inset 0 1px rgba(255,255,255,.09);
            }
        }
        @media (max-width: 800px) {
            .dd-hero { padding: 19px 17px; border-radius: 18px; }
            .dd-kpi { border-radius: 15px; padding: 14px; }
            [data-testid="stPlotlyChart"], [data-testid="stVegaLiteChart"], [data-testid="stArrowVegaLiteChart"] {
                border-radius: 14px; padding: 3px;
            }
        }

        /* Premium glass treatment for Dashboard charts only. */
        .dd-chart-heading {
            padding: 13px 16px 10px;
            margin: 8px 0 0;
            border: 1px solid rgba(148,178,220,.17);
            border-bottom: 0;
            border-radius: 17px 17px 0 0;
            background: linear-gradient(
                135deg,
                rgba(30,49,78,.58),
                rgba(13,25,45,.48)
            );
        }
        .dd-chart-title {
            color: #edf6ff;
            font-size: 15px;
            font-weight: 750;
            letter-spacing: .1px;
        }
        .dd-chart-subtitle {
            color: #91a8c5;
            font-size: 11px;
            margin-top: 4px;
        }
        [data-testid="stPlotlyChart"] {
            overflow: hidden;
            border: 1px solid rgba(148,178,220,.17);
            border-top: 0;
            border-radius: 0 0 17px 17px;
            padding: 0 8px 7px;
            background: linear-gradient(
                155deg,
                rgba(19,34,56,.58),
                rgba(8,17,32,.68)
            );
            box-shadow:
                0 12px 30px rgba(0,0,0,.13),
                inset 0 1px rgba(255,255,255,.025);
        }
        [data-testid="stPlotlyChart"] .js-plotly-plot {
            background: transparent !important;
        }
        .dd-chart-heading + div {
            margin-top: 0;
        }
        @media (max-width: 800px) {
            .dd-chart-heading {
                padding: 11px 12px 8px;
            }
            .dd-chart-title {
                font-size: 14px;
            }
            [data-testid="stPlotlyChart"] {
                padding: 0 2px 5px;
            }
        }

        </style>
        """,
        unsafe_allow_html=True,
    )


def _safe_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _status_counts(runs):
    success = sum(1 for r in runs if r.get("status") == "success")
    failed = sum(1 for r in runs if r.get("status") == "failed")
    running = sum(1 for r in runs if r.get("status") == "running")
    return success, failed, running



def _hydrate_databricks_results(run: dict, summary: dict, mode: str) -> bool:
    """Load completed native Databricks results into the current UI session.

    The Databricks Job is independent of Streamlit. Therefore the Dashboard
    must re-read the durable Bronze/Silver/Gold tables after the Job finishes
    instead of relying on Pipeline Studio session_state.
    """
    run_id = run.get("run_id")
    dataset_name = run.get("dataset")

    if not run_id or not dataset_name:
        return False

    # Do not repeatedly hit Databricks on every Streamlit rerun after success.
    if st.session_state.get("dashboard_dbx_hydrated_run_id") == run_id:
        return True

    try:
        from dbx_enterprise import connection as dbx_connection

        bronze_df = dbx_connection.read_table(
            "bronze",
            dataset_name,
            mode=mode,
        )
        silver_df = dbx_connection.read_table(
            "silver",
            dataset_name,
            mode=mode,
        )
        gold_df = dbx_connection.read_table(
            "gold",
            dataset_name,
            mode=mode,
        )

        # Shared session state for the Dashboard / other UI pages.
        st.session_state.bronze_df = bronze_df
        st.session_state.silver_result = {
            "df": silver_df,
            "pre_checks": [],
            "post_checks": [],
            "repair_actions": [],
            "quality_score": None,
            "below_minimum": False,
        }
        st.session_state.gold_result = {
            "df": gold_df,
            "kpis": {},
            "group_column": None,
        }
        st.session_state.active_dataset = dataset_name
        st.session_state.last_run_id = run_id

        # Dedicated Dashboard copy so Gold rendering does not depend on
        # storage.router's current mode or DuckDB table list.
        st.session_state.dashboard_dbx_gold = gold_df
        st.session_state.dashboard_dbx_gold_dataset = dataset_name
        st.session_state.dashboard_dbx_gold_run_id = run_id

        # Durable backend evidence.
        for layer in ("bronze", "silver", "gold"):
            try:
                history.log_backend_event(
                    run_id,
                    layer,
                    dataset_name,
                    "databricks",
                    "databricks",
                    False,
                    "",
                )
            except Exception:
                pass

        st.session_state.dashboard_dbx_hydrated_run_id = run_id
        return True

    except Exception as exc:
        # The Job may report SUCCESS slightly before all result tables become
        # queryable. Do not mark the run failed. Retry on the next Dashboard
        # rerun instead.
        st.session_state.dashboard_dbx_hydration_error = str(exc)
        return False



def _sync_persistent_databricks_runs():
    """Synchronize persisted Databricks executions with local history.

    Databricks terminal state is authoritative. Result hydration is
    best-effort and must never prevent a successful/failed Databricks
    execution from being finalized in SQLite.
    """
    try:
        import json
        from database import history
        from dbx_enterprise import jobs as dbx_jobs
        from pipeline import runtime_state

        runs = history.get_runs(limit=25)

        for run in runs:
            if str(run.get("status") or "").lower() != "running":
                continue

            summary = run.get("summary") or {}

            if isinstance(summary, str):
                try:
                    summary = json.loads(summary)
                except Exception:
                    summary = {}

            dbx_run_id = summary.get("dbx_run_id")
            mode = summary.get("mode")

            if not dbx_run_id or not mode:
                continue

            try:
                status = dbx_jobs.get_run_status(
                    str(dbx_run_id),
                    mode=mode,
                )
            except Exception:
                # A temporary Databricks API failure must not turn a
                # legitimately running job into FAILED.
                continue

            lifecycle = str(
                status.get("life_cycle_state") or ""
            ).upper()
            result = str(
                status.get("result_state") or ""
            ).upper()

            if lifecycle in ("PENDING", "RUNNING"):
                # The Databricks stage-status Delta table is the authoritative
                # source for the actual Bronze -> Profiling -> Quality ->
                # Repair -> Silver -> Gold progress.
                #
                # Do NOT force only Bronze to RUNNING here. Dashboard must
                # project the same stage state that Pipeline Studio displays.
                try:
                    from ui.PipelineStudio import _sync_databricks_runtime_state

                    restored = {
                        "run_id": run["run_id"],
                        "dataset": run.get("dataset") or summary.get("dataset") or "",
                        "mode": mode,
                        "summary": summary,
                    }

                    _sync_databricks_runtime_state(restored)
                except Exception:
                    # Databricks polling must never break Dashboard rendering.
                    pass

                continue

            # ---------------------------------------------------------
            # TERMINAL SUCCESS
            #
            # Finalize SQLite FIRST. Hydration is optional and must
            # never be able to leave a completed Databricks run stuck
            # in RUNNING state.
            # ---------------------------------------------------------
            if lifecycle == "TERMINATED" and result == "SUCCESS":
                success_summary = {
                    **summary,
                    "result_state": result,
                    "life_cycle_state": lifecycle,
                    "databricks_run_page_url": status.get(
                        "run_page_url", ""
                    ),
                    "results_hydrated": False,
                }

                # Authoritative state transition.
                history.finish_run(
                    run["run_id"],
                    "success",
                    success_summary,
                )

                # Reconstruct the completed visual state from the
                # durable SQLite record. This is necessary because the
                # in-memory runtime may not exist after page navigation.
                runtime_state.recover_run(run["run_id"])

                if runtime_state.get_run(run["run_id"]) is not None:
                    for stage in (
                        "bronze",
                        "profiling",
                        "quality",
                        "repair",
                        "silver",
                        "gold",
                    ):
                        runtime_state.update_stage(
                            run["run_id"],
                            stage,
                            "success",
                            message="Completed by Databricks Spark Job",
                        )

                # Hydration is deliberately best-effort.
                try:
                    hydrated = _hydrate_databricks_results(
                        run,
                        summary,
                        mode,
                    )

                    if hydrated:
                        success_summary["results_hydrated"] = True
                        history.finish_run(
                            run["run_id"],
                            "success",
                            success_summary,
                        )

                except Exception as hydration_error:
                    success_summary["hydration_error"] = str(
                        hydration_error
                    )

                    # Keep the authoritative SUCCESS state while
                    # recording why optional result hydration failed.
                    try:
                        history.finish_run(
                            run["run_id"],
                            "success",
                            success_summary,
                        )
                    except Exception:
                        pass

                continue

            # ---------------------------------------------------------
            # TERMINAL FAILURE
            # ---------------------------------------------------------
            if lifecycle in (
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR",
            ):
                error_message = (
                    f"Databricks Job {dbx_run_id}: "
                    f"{lifecycle} / "
                    f"{result or 'no result state'}"
                )

                detailed_error = (
                    status.get("error_message")
                    or status.get("state_message")
                    or ""
                )

                if detailed_error:
                    error_message += f" ? {detailed_error}"

                runtime_state.update_stage(
                    run["run_id"],
                    "bronze",
                    "failed",
                    message=error_message,
                )

                history.finish_run(
                    run["run_id"],
                    "failed",
                    {
                        **summary,
                        "reason": "databricks_job_failed",
                        "error": error_message,
                        "result_state": result,
                        "life_cycle_state": lifecycle,
                    },
                )

    except Exception as exc:
        # Dashboard must remain usable even if synchronization itself
        # encounters an unexpected error.
        print(
            "WARNING: Databricks synchronization failed:",
            repr(exc),
        )


@st.fragment(run_every="2s")
def _render_live_pipeline():
    """Synchronize persisted Databricks runs without rebuilding the page."""
    try:
        _sync_persistent_databricks_runs()
    except Exception as exc:
        print("WARNING: Databricks live sync failed:", repr(exc))




def _render_analytics(runs):
    """Display persisted execution analytics using responsive glass-style charts."""
    import plotly.graph_objects as go

    st.markdown(
        '<div class="dd-section">Reliability Analytics</div>',
        unsafe_allow_html=True,
    )

    def chart_title(title, subtitle):
        st.markdown(
            f'<div class="dd-chart-heading">'
            f'<div class="dd-chart-title">{html.escape(title)}</div>'
            f'<div class="dd-chart-subtitle">{html.escape(subtitle)}</div>'
            f'</div>',
            unsafe_allow_html=True,
        )

    def glass_figure(height=340):
        fig = go.Figure()
        light_theme = st.session_state.get("dd_theme", "dark") == "light"
        fig.update_layout(
            template="plotly_white" if light_theme else "plotly_dark",
            autosize=True,
            height=height,
            margin=dict(l=18, r=22, t=22, b=42),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="#FFFFFF" if light_theme else "rgba(9,18,34,0.24)",
            font=dict(
                family="Inter, Segoe UI, sans-serif",
                color="#172033" if light_theme else "#dbeafe",
                size=11,
            ),
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="left",
                x=0,
                bgcolor="rgba(0,0,0,0)",
                font=dict(size=10, color="#475569" if light_theme else "#b8c9df"),
            ),
            hoverlabel=dict(
                bgcolor="#FFFFFF" if light_theme else "#101e34",
                bordercolor="rgba(100,190,255,.45)",
                font=dict(color="#172033" if light_theme else "#eff8ff", size=12),
            ),
        )
        fig.update_xaxes(
            showgrid=False,
            zeroline=False,
            showline=False,
            tickfont=dict(color="#475569" if light_theme else "#9fb3cc", size=10),
            automargin=True,
        )
        fig.update_yaxes(
            showgrid=True,
            gridcolor="rgba(148,163,184,0.25)" if light_theme else "rgba(148,163,184,0.12)",
            zeroline=False,
            showline=False,
            tickfont=dict(color="#475569" if light_theme else "#9fb3cc", size=10),
            automargin=True,
        )
        return fig

    def show_chart(fig, height=340):
        fig.update_layout(height=height)
        st.plotly_chart(
            fig,
            use_container_width=True,
            config={
                "displayModeBar": False,
                "responsive": True,
                "scrollZoom": False,
            },
        )

    quality_rows = []
    repair_rows = []
    run_rows = []

    for run in runs:
        run_id = run.get("run_id")
        started = run.get("started_at")

        try:
            timestamp = pd.to_datetime(
                started,
                unit="s" if isinstance(started, (int, float)) else None,
                errors="coerce",
            )
            if pd.notna(timestamp):
                run_rows.append({
                    "Date": timestamp.strftime("%Y-%m-%d"),
                    "Status": str(run.get("status") or "unknown").title(),
                })
        except Exception:
            pass

        if not run_id:
            continue

        try:
            checks = history.get_quality_checks(run_id)
            passed = sum(bool(x.get("passed")) for x in checks)
            failed = sum(not bool(x.get("passed")) for x in checks)
            if checks:
                quality_rows.append({
                    "Run": str(run_id)[:10],
                    "Passed": passed,
                    "Failed": failed,
                })
        except Exception:
            pass

        try:
            repair_rows.extend(history.get_repairs(run_id))
        except Exception:
            pass

    # 1. Pipeline execution trend.
    left, right = st.columns(2)

    with left:
        chart_title(
            "Pipeline execution trend",
            "Daily execution history by status",
        )

        if run_rows:
            trend = pd.DataFrame(run_rows)
            trend = (
                trend.groupby(["Date", "Status"])
                .size()
                .unstack(fill_value=0)
                .sort_index()
            )

            fig = glass_figure(350)

            status_colors = {
                "Success": "#42d6ad",
                "Failed": "#ff718b",
                "Running": "#73baff",
                "Pending": "#f4c56a",
                "Unknown": "#9baac0",
            }

            for status in trend.columns:
                color = status_colors.get(str(status), "#a78bfa")
                values = trend[status]

                fig.add_trace(go.Scatter(
                    x=trend.index.tolist(),
                    y=values.tolist(),
                    name=str(status),
                    mode="lines+markers",
                    line=dict(
                        color=color,
                        width=2.8,
                        shape="spline",
                        smoothing=0.7,
                    ),
                    marker=dict(size=7, color=color),
                    fill="tozeroy" if str(status) == "Success" else None,
                    fillcolor="rgba(66,214,173,0.07)",
                    hovertemplate=(
                        "<b>%{x}</b><br>"
                        + html.escape(str(status))
                        + ": %{y}<extra></extra>"
                    ),
                ))

            fig.update_yaxes(rangemode="tozero", title_text="Runs")
            fig.update_xaxes(title_text="Execution date")
            show_chart(fig)
        else:
            st.info("No usable execution timestamps are available.")

    # 2. Quality checks by run.
    with right:
        chart_title(
            "Quality checks by run",
            "Passed and failed validation checks",
        )

        if quality_rows:
            quality = pd.DataFrame(quality_rows)
            fig = glass_figure(350)

            fig.add_trace(go.Bar(
                x=quality["Run"],
                y=quality["Passed"],
                name="Passed",
                marker=dict(
                    color="#42d6ad",
                    line=dict(color="rgba(130,255,220,.35)", width=1),
                ),
                hovertemplate="Run %{x}<br>Passed: %{y}<extra></extra>",
            ))

            fig.add_trace(go.Bar(
                x=quality["Run"],
                y=quality["Failed"],
                name="Failed",
                marker=dict(
                    color="#ff718b",
                    line=dict(color="rgba(255,170,190,.35)", width=1),
                ),
                hovertemplate="Run %{x}<br>Failed: %{y}<extra></extra>",
            ))

            fig.update_layout(
                barmode="group",
                bargap=0.30,
                legend=dict(orientation="h", y=1.02, x=0),
            )
            fig.update_yaxes(rangemode="tozero", title_text="Checks")
            fig.update_xaxes(title_text="Run ID", tickangle=-25)
            show_chart(fig)
        else:
            st.info("No persisted quality-check results are available.")

    # 3. Repair activity.
    left, right = st.columns(2)

    with left:
        chart_title(
            "Repair activity",
            "Rows affected by recorded repair actions",
        )

        if repair_rows:
            repair_df = pd.DataFrame(repair_rows)

            if "rows_affected" not in repair_df.columns:
                repair_df["rows_affected"] = 0

            if "action" not in repair_df.columns:
                repair_df["action"] = "Unknown"

            repair_df["rows_affected"] = pd.to_numeric(
                repair_df["rows_affected"],
                errors="coerce",
            ).fillna(0)

            repair_df["action"] = (
                repair_df["action"].fillna("Unknown").astype(str)
            )

            repairs = (
                repair_df.groupby("action")["rows_affected"]
                .sum()
                .sort_values(ascending=True)
            )

            fig = glass_figure(max(300, min(420, 170 + len(repairs) * 35)))

            fig.add_trace(go.Bar(
                x=repairs.values.tolist(),
                y=repairs.index.tolist(),
                orientation="h",
                marker=dict(
                    color=[
                        "#789bff",
                        "#55c9de",
                        "#8b83e8",
                        "#57d5b2",
                        "#e3b66a",
                    ] * ((len(repairs) // 5) + 1),
                    line=dict(color="rgba(190,210,255,.24)", width=1),
                    cornerradius=7,
                ),
                text=repairs.values.tolist(),
                textposition="outside",
                cliponaxis=False,
                hovertemplate=(
                    "<b>%{y}</b><br>Rows affected: %{x}<extra></extra>"
                ),
            ))

            fig.update_xaxes(rangemode="tozero", title_text="Rows affected")
            fig.update_yaxes(showgrid=False)
            show_chart(fig, fig.layout.height)
            st.caption(f"{len(repair_rows)} recorded repair actions.")
        else:
            st.info("No recorded repair actions are available.")

    # 4. Execution backend distribution.
    with right:
        chart_title(
            "Execution backend distribution",
            "Recorded execution events by backend",
        )

        try:
            events = history.get_backend_events(limit=200)

            if events:
                frame = pd.DataFrame(events)

                frame["actual_backend"] = (
                    frame["actual_backend"]
                    .replace("", "unknown")
                    .fillna("unknown")
                )

                counts = frame["actual_backend"].value_counts().sort_values()

                backend_palette = {
                    "databricks": "#6da5ff",
                    "duckdb": "#53d5b5",
                    "unknown": "#91a3bb",
                }

                colors = [
                    backend_palette.get(
                        str(name).lower(),
                        "#a78bfa",
                    )
                    for name in counts.index
                ]

                fig = glass_figure(max(300, min(420, 170 + len(counts) * 42)))

                fig.add_trace(go.Bar(
                    x=counts.values.tolist(),
                    y=counts.index.tolist(),
                    orientation="h",
                    marker=dict(
                        color=colors,
                        line=dict(color="rgba(190,210,255,.24)", width=1),
                        cornerradius=7,
                    ),
                    text=counts.values.tolist(),
                    textposition="outside",
                    cliponaxis=False,
                    hovertemplate=(
                        "<b>%{y}</b><br>Recorded events: %{x}<extra></extra>"
                    ),
                ))

                fig.update_xaxes(rangemode="tozero", title_text="Events")
                fig.update_yaxes(showgrid=False)
                show_chart(fig, fig.layout.height)
                st.caption("Based on recorded backend events.")
            else:
                st.info("No backend execution records are available.")
        except Exception:
            st.info("Backend history is currently unavailable.")

def render():
    # Reconcile abandoned local executions before calculating operational KPIs.
    # This prevents historical Streamlit interruptions from appearing forever
    # as active pipeline runs.
    try:
        history.reconcile_stale_runs(max_running_seconds=900)
    except Exception:
        # Dashboard availability must not depend on reconciliation.
        pass

    _inject_css()

    settings = load_settings()
    mode = current_mode(settings)

    # ========================================================
    runs = history.get_runs(limit=100)

    total_runs = len(runs)
    success_runs, failed_runs, running_runs = _status_counts(runs)

    try:
        tables = db.list_tables("gold")
    except Exception:
        tables = []

    success_rate = round((success_runs / total_runs) * 100) if total_runs else None

    health = success_rate

    # ------------------------------------------------------------------
    # Hero
    # ------------------------------------------------------------------

    mode_label = "Enterprise Mode" if mode == "enterprise" else "Demo Mode"
    mode_class = "" if mode == "enterprise" else "demo"

    st.markdown(
        f"""
        <div class="dd-shell">
            <div class="dd-hero">
                <div class="dd-eyebrow">Autonomous Data Reliability Platform</div>
                <div class="dd-title">DataDoctor AI</div>
                <div class="dd-subtitle">
                    Observe → Diagnose → Generate Fix → Repair → Verify
                </div>
                <div class="dd-mode">
                    <span class="dd-dot {mode_class}"></span>
                    {html.escape(mode_label)}
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # ------------------------------------------------------------------
    # KPI cards
    # ------------------------------------------------------------------

    k1, k2, k3, k4 = st.columns(4)

    cards = [
        ("Pipeline Runs", f"{total_runs:,}", "execution history"),
        ("Success Rate", f"{success_rate}%" if success_rate is not None else "—", "pipeline reliability"),
        ("Active Runs", f"{running_runs:,}", "currently processing"),
        ("Gold Datasets", f"{len(tables):,}", "materialized outputs"),
    ]

    for col, (label, value, meta) in zip((k1, k2, k3, k4), cards):
        with col:
            st.html(
                f"""
                <div class="dd-kpi">
                    <div class="dd-kpi-label">{label}</div>
                    <div class="dd-kpi-value">{value}</div>
                    <div class="dd-kpi-meta">{meta}</div>
                </div>
                """,
            )

    _render_live_pipeline()
    browser_live.render(mode=mode, height=430, theme=st.session_state.get("dd_theme", "dark"))

    from ui.ingestion_monitor import render_ingestion_monitor
    render_ingestion_monitor(detailed=False)

    _render_analytics(runs)

    # ------------------------------------------------------------------
    # Health + incident
    # ------------------------------------------------------------------

    st.markdown(
        '<div class="dd-section">Pipeline Intelligence</div>',
        unsafe_allow_html=True,
    )

    left, right = st.columns([1, 1])

    with left:
        reliability = success_rate

        health_rows = ([("Execution Reliability", reliability)]
                       if reliability is not None else [])
        if not health_rows:
            st.info("Reliability is unavailable until pipeline runs are recorded.")

        health_html = ""

        for label, value in health_rows:
            health_html += f"""
            <div class="health-line">
                <div class="health-label">
                    <span>{label}</span>
                    <span>{value}%</span>
                </div>
                <div class="health-track">
                    <div class="health-fill" style="width:{value}%"></div>
                </div>
            </div>
            """

        st.markdown(
            f"""
            <div class="dd-panel">
                <div class="dd-panel-title">Pipeline Health</div>
                {health_html}
            </div>
            """,
            unsafe_allow_html=True,
        )

    with right:
        latest_failed = next(
            (r for r in runs if r.get("status") == "failed"),
            None,
        )

        st.markdown("### Failure History")

        with st.container(border=True):
            if latest_failed:
                run_id = latest_failed.get("run_id", "unknown")
                st.warning("Historical pipeline failure")
                run_col, action_col = st.columns([3, 1])

                with run_col:
                    st.markdown(
                        f"**Latest failed run:** `{html.escape(str(run_id))}`"
                    )

                with action_col:
                    if st.button(
                        "Diagnose",
                        type="primary",
                        use_container_width=True,
                        key=f"dashboard_diagnose_{run_id}",
                    ):
                        st.session_state["dd_pending_monitor_run"] = run_id
                        st.session_state["dd_navigate_to_monitor"] = True
                        st.rerun()

                st.caption(
                    "This run is recorded as failed. Its current resolution "
                    "status is not established by the execution history."
                )
            else:
                st.success("No failed runs in recent history")
                st.caption("This does not confirm that all data-quality checks have passed.")

    # ------------------------------------------------------------------
    # Recent runs
    # ------------------------------------------------------------------

    if runs:
        st.markdown(
            '<div class="dd-section">Recent Pipeline Activity</div>',
            unsafe_allow_html=True,
        )

        df_runs = pd.DataFrame(runs)

        available = [
            c
            for c in ["run_id", "dataset", "status", "started_at"]
            if c in df_runs.columns
        ]

        if available:
            df_view = df_runs[available].copy()

            if "started_at" in df_view.columns:
                try:
                    df_view["started_at"] = pd.to_datetime(
                        df_view["started_at"],
                        unit="s",
                        errors="coerce",
                    )
                except Exception:
                    pass

            st.dataframe(
                df_view,
                use_container_width=True,
                hide_index=True,
                height="content",
            )


    # ------------------------------------------------------------------
    # Gold datasets
    # ------------------------------------------------------------------

    if tables:
        st.markdown(
            '<div class="dd-section">Gold Layer</div>',
            unsafe_allow_html=True,
        )

        for table_name in tables:
            with st.expander(f"📦 {table_name}"):
                try:
                    gdf = db.read_table("gold", table_name)
                    st.dataframe(
                        gdf.head(20),
                        use_container_width=True,
                        hide_index=True,
                    )
                except Exception as exc:
                    st.warning(f"Could not load table: {exc}")
