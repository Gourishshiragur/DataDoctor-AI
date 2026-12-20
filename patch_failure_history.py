from pathlib import Path
import shutil
import time
import re
import py_compile

alerts_path = Path("monitoring/alerts.py")
monitor_path = Path("ui/Monitor.py")

alerts = alerts_path.read_text(encoding="utf-8-sig")
monitor = monitor_path.read_text(encoding="utf-8-sig")

# ---------- ALERTS ----------
start = alerts.find("def get_active_alerts(")
end = alerts.find("\ndef health_summary(", start)

if start < 0 or end < 0:
    raise SystemExit("Cannot locate alert functions. No changes made.")

new_alerts = '''def _summary(run):
    raw = run.get("summary") or {}
    if isinstance(raw, str):
        try:
            import json
            raw = json.loads(raw)
        except Exception:
            return {}
    return raw if isinstance(raw, dict) else {}


def _databricks_run_id(run_id):
    try:
        import re
        for event in history.get_events(run_id):
            message = str(event.get("message") or "")
            match = re.search(
                r"Databricks Job submitted independently\\\\s*-\\\\s*run_id\\\\s+([0-9]+)",
                message,
                re.IGNORECASE,
            )
            if match:
                return match.group(1)
    except Exception:
        pass
    return None


def get_active_alerts(limit_runs: int = 10) -> list[dict]:
    alerts = []

    for run in history.get_runs(limit=limit_runs):
        run_id = str(run.get("run_id") or "")
        checks = history.get_quality_checks(run_id)

        failed_checks = [
            c for c in checks
            if not c["passed"] and c["layer"] == "silver"
        ]

        for check in failed_checks:
            alerts.append({
                "run_id": run_id,
                "dataset": run["dataset"],
                "severity": "warning",
                "message": (
                    f"Quality check '{check['check_name']}' "
                    "is still failing on Silver."
                ),
                "details": check["details"],
            })

        if str(run.get("status") or "").lower() != "failed":
            continue

        summary = _summary(run)
        reason = str(summary.get("reason") or "not_recorded")
        is_timeout = reason.lower() == "stale_run_reconciled"

        dbx_id = (
            summary.get("dbx_run_id")
            or _databricks_run_id(run_id)
        )

        if is_timeout:
            message = (
                "Execution outcome unverified: local monitoring timed out. "
                "The actual Databricks result has not been confirmed."
            )
            severity = "warning"
        else:
            message = (
                summary.get("error")
                or summary.get("message")
                or f"Execution recorded as failed. Reason: {reason}"
            )
            severity = "error"

        alerts.append({
            "run_id": run_id,
            "dataset": run.get("dataset"),
            "severity": severity,
            "message": message,
            "details": {
                "reason": reason,
                "classification": summary.get("classification"),
                "engine": summary.get("engine") or summary.get("backend"),
                "mode": summary.get("mode"),
                "databricks_run_id": dbx_id,
                "repairable": summary.get("repairable"),
            },
        })

    return alerts

'''

alerts_updated = alerts[:start] + new_alerts + alerts[end:]


# ---------- MONITOR ----------
anchor = '''    st.divider()
    st.subheader("Diagnose & Repair")
'''

if monitor.count(anchor) != 1:
    raise SystemExit("Cannot uniquely locate Diagnose & Repair section.")

failure_ui = '''    # ------------------------------------------------------------
    # EXECUTION FAILURE HISTORY
    # ------------------------------------------------------------
    failure_history_runs = [
        r for r in history.get_runs(limit=100)
        if (
            (r.get("started_at") or 0) >= cutoff
            and str(r.get("status") or "").lower() == "failed"
        )
    ]

    st.divider()
    st.subheader("Execution Failure History")
    st.caption(
        "Investigate recorded failures, monitoring timeouts and "
        "the original execution event timeline."
    )

    if failure_history_runs:
        failure_options = {
            (
                f"{r.get('dataset', 'Unknown')} | "
                f"{r.get('run_id')} | FAILED"
            ): r
            for r in failure_history_runs
        }

        failure_label = st.selectbox(
            "Select execution to investigate",
            list(failure_options.keys()),
            key="monitor_failure_history_run",
        )

        selected_failure = failure_options[failure_label]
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
                    r"Databricks Job submitted independently\\\\s*-\\\\s*run_id\\\\s+([0-9]+)",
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
            "Unverified timeout" if is_timeout else reason
        ))
        c4.metric("Failed stage", failed_stage)

        if is_timeout:
            st.warning(
                "This is a local monitoring timeout, not a confirmed "
                "Databricks job failure. Its actual outcome remains unverified."
            )
        else:
            st.error(str(failure_message))

        if recovered_dbx_id:
            st.caption("Recovered Databricks execution ID:")
            st.code(str(recovered_dbx_id))

        with st.expander("Complete failure metadata", expanded=True):
            st.json(failure_summary)

        st.markdown("**Execution Event Timeline**")

        if failure_events:
            timeline = []

            for event in failure_events:
                timestamp = event.get("ts")

                try:
                    time_text = time.strftime(
                        "%Y-%m-%d %H:%M:%S",
                        time.localtime(float(timestamp)),
                    )
                except (TypeError, ValueError, OverflowError):
                    time_text = "Unknown"

                timeline.append({
                    "Time": time_text,
                    "Stage": event.get("stage"),
                    "Level": event.get("level"),
                    "Message": event.get("message"),
                })

            import pandas as pd

            st.dataframe(
                pd.DataFrame(timeline),
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.info("No execution events were recorded for this run.")

    else:
        st.success("No failed executions in the selected monitoring period.")

'''

monitor_updated = monitor.replace(
    anchor,
    failure_ui + "\n" + anchor,
    1,
)

# ---------- BACKUP AND VALIDATE ----------
stamp = time.strftime("%Y%m%d_%H%M%S")
backups = [
    alerts_path.with_name(
        alerts_path.name + ".before_failure_history_" + stamp
    ),
    monitor_path.with_name(
        monitor_path.name + ".before_failure_history_" + stamp
    ),
]

shutil.copy2(alerts_path, backups[0])
shutil.copy2(monitor_path, backups[1])

try:
    alerts_path.write_text(alerts_updated, encoding="utf-8")
    monitor_path.write_text(monitor_updated, encoding="utf-8")

    py_compile.compile(str(alerts_path), doraise=True)
    py_compile.compile(str(monitor_path), doraise=True)

except Exception:
    shutil.copy2(backups[0], alerts_path)
    shutil.copy2(backups[1], monitor_path)
    raise

print("FAILURE HISTORY PATCH SUCCESSFUL")
print("Backup:", backups[0])
print("Backup:", backups[1])
print("Both Python files compiled successfully.")
