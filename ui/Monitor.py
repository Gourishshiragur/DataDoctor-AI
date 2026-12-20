"""DataDoctorAI Monitor ? operational health, alerts and real self-healing repair."""
from __future__ import annotations

import json
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import streamlit as st

from ai.repair_engine import preview_repair, apply_approved_repair
from config.settings import current_mode, get_monitoring_settings, get_quality_settings, load_settings
from database import history
from ingestion import event_store
from monitoring import alerts
from pipeline import quality, runtime_state
from storage import router as db
from ui import browser_live




def _format_ist_timestamp(value, fmt="%Y-%m-%d %H:%M:%S"):
    """Format Unix timestamps consistently in India Standard Time."""
    try:
        if value is None or value == "":
            return "Unknown"
        return datetime.fromtimestamp(float(value), tz=ZoneInfo("Asia/Kolkata")).strftime(fmt)
    except (TypeError, ValueError, OverflowError, OSError):
        return "Unknown"


def _inject_monitor_typography():
    st.markdown("""
    <style>
    /* Main Monitor typography */
    .stApp {
        font-family: "Segoe UI", sans-serif;
        font-size: 15px;
    }

    /* Main and section headings */
    .stApp h1, .stApp h2, .stApp h3 {
        font-family: "Trebuchet MS", "Segoe UI", sans-serif !important;
        font-weight: 800 !important;
        letter-spacing: -0.035em;
    }

    .stApp h1 { font-size: 2rem !important; }
    .stApp h2 { font-size: 1.55rem !important; }
    .stApp h3 { font-size: 1.2rem !important; }

    /* Normal paragraphs and markdown */
    [data-testid="stMarkdownContainer"] p {
        font-family: "Segoe UI", sans-serif !important;
        font-size: 15px !important;
        line-height: 1.65 !important;
    }

    /* Labels and descriptions */
    [data-testid="stWidgetLabel"],
    [data-testid="stCaptionContainer"],
    .stApp label {
        font-family: "Segoe UI", sans-serif !important;
        font-size: 13px !important;
        font-weight: 500;
    }

    /* Metric typography */
    [data-testid="stMetricLabel"] {
        font-size: 13px !important;
        font-weight: 650 !important;
    }

    [data-testid="stMetricValue"] {
        font-family: "Segoe UI", sans-serif !important;
        font-size: 1.65rem !important;
        font-weight: 750 !important;
    }

    /* Technical diagnostics */
    [data-testid="stJson"],
    [data-testid="stCode"],
    pre, code {
        font-family: "Cascadia Code", "Consolas", monospace !important;
        font-size: 13px !important;
        line-height: 1.7 !important;
    }

    /* Tables and execution timelines */
    [data-testid="stDataFrame"],
    [data-testid="stTable"] {
        font-family: "Segoe UI", sans-serif !important;
        font-size: 13px !important;
    }

    /* Expandable sections */
    [data-testid="stExpander"] summary p {
        font-family: "Trebuchet MS", "Segoe UI", sans-serif !important;
        font-size: 14px !important;
        font-weight: 750 !important;
    }

    /* Alerts */
    [data-testid="stAlert"] p {
        font-family: "Segoe UI", sans-serif !important;
        font-size: 14px !important;
        line-height: 1.6 !important;
    }
    </style>
    """, unsafe_allow_html=True)



def _summary(run):
    raw = run.get("summary") or {}
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except Exception:
            return {}
    return raw if isinstance(raw, dict) else {}


def _display_label(value, fallback="Not available"):
    text = str(value or "").strip()

    if not text or text.lower() in {
        "not_recorded", "not recorded", "unknown", "none"
    }:
        return fallback

    known_labels = {
        "stale_run_reconciled": "Monitoring timeout",
        "local_execution_timeout": "Local monitoring timeout",
        "databricks_job_failed": "Databricks job failure",
        "execution_failed": "Pipeline execution failure",
    }

    if text.lower() in known_labels:
        return known_labels[text.lower()]

    return text.replace("_", " ").replace("-", " ").capitalize()


def _backend_for_execution_layer(run, layer, execution_mode):
    run_id = run["run_id"]
    events = history.get_backend_events(run_id=run_id)

    matching = [
        event for event in events
        if str(event.get("layer") or "").lower() == layer.lower()
    ]

    actual_backends = {
        str(event.get("actual_backend") or "").strip().lower()
        for event in matching
        if event.get("actual_backend")
    }

    if len(actual_backends) > 1:
        raise RuntimeError(
            f"Multiple storage backends are recorded for {layer} "
            f"in execution {run_id}. Repair is blocked."
        )

    if len(actual_backends) == 1:
        actual = next(iter(actual_backends))
    else:
        summary = _summary(run)
        engine = str(summary.get("engine") or "").lower()
        recorded_backend = str(summary.get("backend") or "").lower()

        # Native Databricks notebook jobs write directly to Databricks;
        # they may not produce router backend-event records on failure.
        if engine in {"databricks", "databricks_job", "native_databricks"} or recorded_backend == "databricks":
            actual = "databricks"
        else:
            # Try the next layer. Never guess the backend for a local run.
            return None, None

    if actual == "duckdb":
        from storage import db as backend
        return backend, actual

    if actual == "databricks":
        if execution_mode not in {"demo", "enterprise"}:
            raise RuntimeError(
                "Original Databricks execution mode is missing. Repair blocked."
            )
        from dbx_enterprise import connection as backend
        return backend, actual

    raise RuntimeError(f"Unsupported execution storage backend: {actual}")


def _load_repair_source(run, preferred_layer=None):
    run_id = run["run_id"]
    dataset = run["dataset"]
    summary = _summary(run)

    reason = str(summary.get("reason") or "").lower()
    classification = str(summary.get("classification") or "").lower()

    if reason == "stale_run_reconciled" or classification == "local_execution_timeout":
        raise RuntimeError("Execution outcome is unverified. Repair is blocked.")

    if summary.get("repairable") is False:
        raise RuntimeError("This incident is explicitly marked as non-repairable.")

    execution_mode = str(summary.get("mode") or "").strip().lower()
    layers = [preferred_layer] if preferred_layer else ["bronze", "silver"]

    for layer in layers:
        if layer not in {"bronze", "silver"}:
            continue

        backend, backend_name = _backend_for_execution_layer(
            run, layer, execution_mode
        )
        if backend is None:
            continue

        kwargs = {"run_id": run_id}
        if backend_name == "databricks":
            kwargs["mode"] = execution_mode

        if backend.table_exists(layer, dataset, **kwargs):
            source_df = backend.read_table(layer, dataset, **kwargs)
            if source_df is not None and not source_df.empty:
                working_df = source_df.drop(
                    columns=["_ingested_at", "_row_hash"],
                    errors="ignore",
                ).copy()

                return {
                    "df": working_df,
                    "layer": layer,
                    "backend": backend,
                    "backend_name": backend_name,
                    "mode": execution_mode,
                }

    raise RuntimeError(
        f"No materialized {dataset} data was found in the selected source layer(s)."
    )


def _preview_repair_run(run):
    source = _load_repair_source(run)
    working_df = source["df"]
    run_id = run["run_id"]

    quality_settings = get_quality_settings(load_settings())
    pre_checks = quality.run_all_checks(working_df, quality_settings)

    for check in pre_checks:
        history.log_quality_check(
            run_id, check["check_name"], "repair_precheck",
            check["passed"], check["details"],
        )

    candidate_df, actions, preview_summary = preview_repair(working_df)

    if not actions:
        return {
            "approval_required": False,
            "actions": [],
            "score": quality.quality_score(pre_checks),
        }

    proposal = {
        "actions": actions,
        "summary": preview_summary,
        "quality_before": quality.quality_score(pre_checks),
        "source_layer": source["layer"],
        "backend": source["backend_name"],
        "execution_mode": source["mode"],
        "source_rows": len(working_df),
    }

    approval_id = history.create_repair_proposal(
        run_id, run["dataset"], proposal
    )

    history.log_event(
        run_id,
        "repair",
        f"Repair proposal {approval_id} created. "
        f"{len(actions)} action(s) await human approval. No data was changed.",
        level="warning",
    )

    return {
        "approval_required": True,
        "approval_id": approval_id,
        "actions": actions,
        "summary": preview_summary,
        "score": proposal["quality_before"],
    }


def _execute_approved_repair(approval):
    approval_id = approval["approval_id"]

    if approval.get("status") != "approved":
        raise RuntimeError("Only approved proposals can be executed.")

    proposal = approval["proposal"]
    run_id = approval["run_id"]

    runs = history.get_runs(limit=500)
    run = next(
        (item for item in runs if item.get("run_id") == run_id),
        None,
    )
    if run is None:
        raise RuntimeError("Original pipeline run could not be found.")

    source = _load_repair_source(run, proposal["source_layer"])
    working_df = source["df"]

    if source["backend_name"] != proposal["backend"]:
        raise RuntimeError("Storage backend changed. Approved repair is blocked.")

    candidate_df, actions = apply_approved_repair(
        working_df,
        proposal["actions"],
        explain=True,
    )

    quality_settings = get_quality_settings(load_settings())
    post_checks = quality.run_all_checks(candidate_df, quality_settings)
    score_after = quality.quality_score(post_checks)
    minimum_score = quality_settings.get("minimum_score", 70)

    for check in post_checks:
        history.log_quality_check(
            run_id, check["check_name"], "silver",
            check["passed"], check["details"],
        )

    if score_after < minimum_score:
        history.finish_repair_proposal(
            approval_id, False,
            {"reason": "Quality score below minimum", "quality_after": score_after},
        )
        raise RuntimeError(
            f"Post-repair quality {score_after}/100 is below "
            f"the required {minimum_score}/100. Silver was not written."
        )

    write_kwargs = {"run_id": run_id}
    if source["backend_name"] == "databricks":
        write_kwargs["mode"] = source["mode"]

    source["backend"].write_table(
        "silver", approval["dataset"], candidate_df, **write_kwargs
    )

    for action in actions:
        history.log_repair(
            run_id,
            action["column_name"],
            action["issue"],
            action["action"],
            action["rows_affected"],
            action["source"],
        )

    history.log_backend_event(
        run_id, "silver", approval["dataset"],
        source["backend_name"], source["backend_name"], False,
        "Human-approved repair saved and quality-verified.",
    )

    execution_summary = {
        "source_layer": source["layer"],
        "backend": source["backend_name"],
        "repair_actions": len(actions),
        "rows_before": len(working_df),
        "rows_after": len(candidate_df),
        "quality_before": proposal["quality_before"],
        "quality_after": score_after,
        "verified": True,
    }

    if not history.finish_repair_proposal(
        approval_id, True, execution_summary
    ):
        raise RuntimeError("Repair was written, but approval execution status could not be recorded.")

    history.finish_run(
        run_id,
        "success",
        {
            **_summary(run),
            "resolution": "human_approved_repair",
            **execution_summary,
        },
    )

    runtime_state.update_stage(
        run_id, "repair", "success",
        rows_in=len(working_df),
        rows_out=len(candidate_df),
        message=f"Approved repair verified. Quality: {score_after}/100",
    )

    return {"actions": actions, "score_after": score_after}



def render():
    _inject_monitor_typography()
    st.title("Monitor")

    settings = load_settings()
    monitor_mode = current_mode(settings)
    browser_live.render(mode=monitor_mode, height=430, theme=st.session_state.get("dd_theme", "dark"))

    from ui.ingestion_monitor import render_ingestion_monitor
    render_ingestion_monitor(detailed=True)

    history_days = get_monitoring_settings(settings).get("history_days", 30)
    cutoff = time.time() - history_days * 86400

    st.caption(
        f"Showing the last {history_days} days (change under Settings -> Monitoring)."
    )

    health = alerts.health_summary()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Runs", health["total_runs"])
    c2.metric("Succeeded", health["succeeded"])
    c3.metric("Failed", health["failed"])
    c4.metric("Success Rate", f"{health['success_rate']}%")

    st.divider()
    st.subheader("Active Alerts")

    active_alerts = alerts.get_active_alerts()

    if not active_alerts:
        st.success(
            "No active alerts - all recent runs passed quality checks after self-healing."
        )
    else:
        for a in active_alerts:
            icon = "" if a["severity"] == "error" else ""
            st.markdown(
                f"{icon} **[{a['dataset']}  - run {a['run_id']}]** {a['message']}"
            )

            if a["details"]:
                with st.expander("Technical details", expanded=False):
                    st.json(a["details"])

    # ------------------------------------------------------------
    # EXECUTION FAILURE HISTORY
    # ------------------------------------------------------------
    # Failure investigation history is retained beyond the
    # selected monitoring window. The latest 100 executions
    # remain available for investigation.
    failure_history_runs = [
        r for r in history.get_runs(limit=100)
        if str(r.get("status") or "").lower() == "failed"
    ]

    st.divider()
    st.subheader("Execution Failure History")
    st.caption(
        "Investigate recorded failures, monitoring timeouts and "
        "the original execution event timeline."
    )

    if failure_history_runs:
        failure_options = {}

        for r in failure_history_runs:
            is_timeout = (
                str(_summary(r).get("reason") or "").lower()
                == "stale_run_reconciled"
            )
            outcome = "STATUS UNCONFIRMED" if is_timeout else "FAILED"
            label = (
                f"{r.get('dataset', 'Unknown')} | "
                f"{r.get('run_id')} | {outcome}"
            )
            failure_options[label] = r

        failure_labels = list(failure_options.keys())
        requested_run_id = str(
            st.session_state.get("monitor_selected_run_id") or ""
        )

        # Honour the execution selected on Dashboard.
        requested_label = next(
            (
                label for label, item in failure_options.items()
                if str(item.get("run_id") or "") == requested_run_id
            ),
            None,
        )

        if requested_label:
            st.session_state["monitor_failure_history_run"] = requested_label

        failure_label = st.selectbox(
            "Select execution to investigate",
            failure_labels,
            key="monitor_failure_history_run",
        )

        selected_failure = failure_options[failure_label]
        if str(selected_failure.get("run_id") or "") == requested_run_id:
            st.session_state.pop("monitor_selected_run_id", None)
        failure_id = str(selected_failure.get("run_id") or "")
        failure_summary = _summary(selected_failure)

        failure_events = history.get_events(failure_id)

        error_events = [
            event for event in failure_events
            if str(event.get("level") or "").lower() == "error"
        ]

        reason = str(
            failure_summary.get("reason") or "not_recorded"
        )

        is_timeout = reason.lower() == "stale_run_reconciled"

        recovered_dbx_id = (
            failure_summary.get("dbx_run_id")
            or failure_summary.get("databricks_run_id")
        )

        if not recovered_dbx_id:
            for event in failure_events:
                match = re.search(
                    r"Databricks Job submitted independently\\s*-\\s*run_id\\s+([0-9]+)",
                    str(event.get("message") or ""),
                    re.IGNORECASE,
                )
                if match:
                    recovered_dbx_id = match.group(1)
                    break

        failure_message = (
            failure_summary.get("error")
            or failure_summary.get("message")
            or (
                error_events[-1].get("message")
                if error_events else None
            )
            or "No detailed failure message was persisted."
        )

        failed_stage = (
            failure_summary.get("failed_stage")
            or (
                error_events[-1].get("stage")
                if error_events else None
            )
            or "Not recorded"
        )

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Run ID", failure_id)
        c2.metric("Dataset", selected_failure.get("dataset", "Unknown"))
        c3.metric("Failure type", (
            "Monitoring timeout" if is_timeout else _display_label(reason)
        ))
        c4.metric("Failed stage", _display_label(failed_stage))

        if is_timeout:
            st.warning(
                "DataDoctorAI stopped receiving local status updates before it could "
                "confirm the Databricks result. This does not prove the job failed."
            )
        else:
            st.error(str(failure_message))

        if recovered_dbx_id:
            st.caption("Recovered Databricks execution ID:")
            st.code(str(recovered_dbx_id))

        with st.expander("Technical diagnostics", expanded=False):
            st.json(failure_summary)

        st.markdown("**Execution Event Timeline**")

        if failure_events:
            timeline = []

            for event in failure_events:
                timestamp = event.get("ts")

                try:
                    time_text = _format_ist_timestamp(timestamp)
                except (TypeError, ValueError, OverflowError):
                    time_text = "Unknown"

                timeline.append({
                    "Time": time_text,
                    "Stage": event.get("stage"),
                    "Level": event.get("level"),
                    "Message": event.get("message"),
                })


            st.dataframe(
                pd.DataFrame(timeline),
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.info("No execution events were recorded for this run.")

    else:
        st.success("No failed executions in the selected monitoring period.")


    st.divider()
    st.subheader("Diagnose & Repair")

    st.caption(
        "Diagnose real materialized data and create a repair proposal. "
        "No data is modified until a human approves the proposal."
    )

    runs = [
        r for r in history.get_runs(limit=100)
        if (r.get("started_at") or 0) >= cutoff
        and str(r.get("status") or "").lower() == "failed"
        and not str(_summary(r).get("reason") or "").lower().startswith("orphaned_")
        and _summary(r).get("classification") != "local_execution_timeout"
        and _summary(r).get("reason") != "stale_run_reconciled"
    ]

    if runs:
        options = {
            f"{r['run_id']} - {r['dataset']}": r
            for r in runs
        }

        pending_run_id = st.session_state.pop("dd_pending_monitor_run", None)

        if pending_run_id:
            matching_label = next(
                (
                    label for label, run in options.items()
                    if str(run.get("run_id")) == str(pending_run_id)
                ),
                None,
            )
            if matching_label:
                st.session_state["monitor_repair_run"] = matching_label

        selected_label = st.selectbox(
            "Failed pipeline run",
            list(options.keys()),
            key="monitor_repair_run",
        )

        selected_run = options[selected_label]

        if st.button(
            "Diagnose & Create Repair Proposal",
            type="primary",
            use_container_width=True,
            key=f"preview_repair_{selected_run['run_id']}",
        ):
            try:
                with st.spinner("Inspecting source data and preparing proposal..."):
                    result = _preview_repair_run(selected_run)

                if result["approval_required"]:
                    st.success(
                        f"Proposal created: {result['approval_id']}. "
                        "No data has been modified."
                    )
                    st.dataframe(
                        pd.DataFrame(result["actions"]),
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.info(
                        "No repair actions were required. "
                        f"Current quality score: {result['score']}/100."
                    )
            except Exception as exc:
                st.error(f"Diagnosis failed: {exc}")

    else:
        st.info("No eligible failed runs are available for diagnosis.")

    st.divider()
    st.subheader("Pending Repair Approvals")

    pending = history.list_repair_proposals(status="pending", limit=100)

    if pending:
        for proposal_item in pending:
            approval_id = proposal_item["approval_id"]
            details = proposal_item["proposal"]

            with st.expander(
                f"{proposal_item['dataset']} | {approval_id}",
                expanded=True,
            ):
                st.write(f"Pipeline run: {proposal_item['run_id']}")
                st.write(f"Proposed actions: {len(details.get('actions', []))}")
                st.json(details.get("summary", {}))
                st.dataframe(
                    pd.DataFrame(details.get("actions", [])),
                    use_container_width=True,
                    hide_index=True,
                )

                approve_col, reject_col = st.columns(2)

                if approve_col.button(
                    "Approve & Execute",
                    key=f"approve_{approval_id}",
                    type="primary",
                    use_container_width=True,
                ):
                    try:
                        if not history.decide_repair_proposal(
                            approval_id, "approved", "monitor_user",
                            "Approved through Monitor UI",
                        ):
                            raise RuntimeError("Proposal is no longer pending.")

                        approved = history.get_repair_proposal(approval_id)
                        held_batches = [
                            batch
                            for batch in event_store.get_pending_approval_batches()
                            if batch.get("approval_id") == approval_id
                        ]

                        if held_batches:
                            resumed = event_store.resume_approved_batch(approval_id)
                            history.log_event(
                                approved["run_id"],
                                "repair",
                                f"Human approval recorded. {resumed} event(s) "
                                "queued for worker resumption through Silver and Gold.",
                            )
                            st.success(
                                f"Approved. {resumed} event(s) queued; "
                                "the worker will apply the repair, revalidate, "
                                "and continue to Gold."
                            )
                        else:
                            result = _execute_approved_repair(approved)
                            st.success(
                                f"Approved repair executed and verified. "
                                f"Quality: {result['score_after']}/100."
                            )
                        st.rerun()
                    except Exception as exc:
                        st.error(f"Approved repair execution failed: {exc}")

                if reject_col.button(
                    "Reject",
                    key=f"reject_{approval_id}",
                    use_container_width=True,
                ):
                    if history.decide_repair_proposal(
                        approval_id, "rejected", "monitor_user",
                        "Rejected through Monitor UI",
                    ):
                        rejected = event_store.reject_approval_batch(
                            approval_id,
                            "Repair proposal rejected through Monitor UI.",
                        )
                        st.warning(
                            "Repair proposal rejected. "
                            f"{rejected} held event(s) were stopped; no data was changed."
                        )
                        st.rerun()
                    else:
                        st.error("Proposal is no longer pending.")
    else:
        st.info("There are no pending repair approvals.")

    st.divider()
    st.subheader("Repair History (all runs)")

    repairs = history.get_repairs()

    if repairs:
        rep_df = pd.DataFrame(repairs)

        st.dataframe(
            rep_df,
            use_container_width=True,
            hide_index=True,
        )

        if "issue" in rep_df.columns:
            counts = (
                rep_df["issue"]
                .astype(str)
                .str.extract(r"([a-zA-Z ]+)")
                .fillna("other")
            )

            counts.columns = ["issue_type"]
            counts["count"] = 1

            agg = (
                counts.groupby("issue_type")["count"]
                .sum()
                .reset_index()
                .sort_values("count", ascending=False)
                .head(10)
            )

            fig = px.bar(
                agg,
                x="issue_type",
                y="count",
                title="Most common issues auto-repaired",
            )

            fig.update_layout(
                height=320,
                margin=dict(l=10, r=10, t=40, b=10),
            )

            st.plotly_chart(fig, use_container_width=True)

    else:
        st.caption("No repairs logged yet.")

    st.divider()
    st.subheader("Storage Backend History")
    now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
    st.caption(
        f"Current date/time (IST): {now_ist.strftime('%d %b %Y, %H:%M:%S')} · "
        "Storage rows below show when each operation actually occurred; older dates are historical, not the current date."
    )

    backend_events = [
        e for e in history.get_backend_events(limit=200)
        if e["ts"] >= cutoff
    ]

    if backend_events:
        bdf = pd.DataFrame(backend_events)

        fallback_count = int(bdf["fallback"].sum())
        total = len(bdf)

        if fallback_count:
            st.warning(
                f"{fallback_count}/{total} recent storage operations fell back "
                "to DuckDB (Databricks was requested but unavailable)."
            )
        else:
            st.caption(f"{total} recent storage operations logged.")

        bdf_display = bdf[
            [
                "ts",
                "layer",
                "table_name",
                "requested_backend",
                "actual_backend",
                "fallback",
                "reason",
            ]
        ].copy()

        bdf_display["ts"] = bdf_display["ts"].apply(
            lambda value: _format_ist_timestamp(value)
        )

        st.dataframe(
            bdf_display,
            use_container_width=True,
            hide_index=True,
        )

        # Select an individual backend operation for detailed inspection.
        event_options = {}

        for index, event in enumerate(backend_events):
            event_time = _format_ist_timestamp(event.get("ts"))

            label = (
                f"{event_time} | "
                f"{event.get('layer', '')} | "
                f"{event.get('table_name', '')} | "
                f"{'FALLBACK' if event.get('fallback') else 'NORMAL'} "
                f"| #{index + 1}"
            )
            event_options[label] = event

        if event_options:
            selected_event_label = st.selectbox(
                "Select storage operation to inspect",
                list(event_options.keys()),
                key="monitor_backend_event",
            )

            selected_event = event_options[selected_event_label]

            st.markdown("**Storage operation details**")

            ec1, ec2, ec3 = st.columns(3)
            ec1.metric("Requested", selected_event.get("requested_backend") or "Unknown")
            ec2.metric("Actual", selected_event.get("actual_backend") or "Unknown")
            ec3.metric(
                "Fallback",
                "Yes" if selected_event.get("fallback") else "No",
            )

            st.caption(
                f"Run ID: {selected_event.get('run_id') or 'Not associated'}"
            )

            st.info(
                "Reason: " +
                str(selected_event.get("reason") or "No fallback reason recorded.")
            )

    else:
        st.caption(
            "No storage operations logged yet - run a pipeline in Pipeline Studio."
        )

    st.divider()
    st.subheader("Run Timeline")

    # Timeline is an investigation tool, so it includes older executions
    # rather than being restricted to the monitoring-period filter.
    timeline_runs = history.get_runs(limit=100)

    if timeline_runs:
        timeline_options = {}

        for item in timeline_runs:
            rid = str(item.get("run_id") or "")
            dataset = str(item.get("dataset") or "Unknown")
            status = str(item.get("status") or "unknown").upper()

            try:
                date_text = _format_ist_timestamp(
                    item.get("started_at"), "%Y-%m-%d %H:%M"
                )
            except (TypeError, ValueError, OverflowError):
                date_text = "Unknown date"

            label = f"{dataset} | {status} | {rid} | {date_text}"
            timeline_options[label] = item

        selected_label = st.selectbox(
            "Select an execution to inspect",
            list(timeline_options.keys()),
            key="monitor_timeline_run",
        )

        selected_timeline_run = timeline_options[selected_label]
        selected_id = str(selected_timeline_run.get("run_id") or "")
        selected_timeline_summary = _summary(selected_timeline_run)

        tc1, tc2, tc3 = st.columns(3)
        tc1.metric("Run ID", selected_id)
        tc2.metric("Dataset", selected_timeline_run.get("dataset") or "Unknown")
        tc3.metric("Status", str(selected_timeline_run.get("status") or "Unknown").upper())

        if selected_timeline_summary:
            with st.expander("Technical details", expanded=False):
                st.json(selected_timeline_summary)

        events = history.get_events(selected_id)

        if events:
            timeline_rows = []

            for event in events:
                try:
                    timestamp = _format_ist_timestamp(event.get("ts"))
                except (TypeError, ValueError, OverflowError):
                    timestamp = "Unknown"

                timeline_rows.append({
                    "Time": timestamp,
                    "Stage": event.get("stage"),
                    "Level": event.get("level"),
                    "Message": event.get("message"),
                })

            st.dataframe(
                pd.DataFrame(timeline_rows),
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.caption("No timeline events were logged for this run.")

    else:
        st.caption("No runs yet.")

