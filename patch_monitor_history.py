from pathlib import Path
import shutil
import time
import py_compile

p = Path("ui/Monitor.py")
original = p.read_text(encoding="utf-8-sig")
updated = original

# -------------------------------------------------
# 1. Include historical failures beyond 30 days
# -------------------------------------------------

old = '''    failure_history_runs = [
        r for r in history.get_runs(limit=100)
        if (
            (r.get("started_at") or 0) >= cutoff
            and str(r.get("status") or "").lower() == "failed"
        )
    ]'''

new = '''    # Failure investigation history is retained beyond the
    # selected monitoring window. The latest 100 executions
    # remain available for investigation.
    failure_history_runs = [
        r for r in history.get_runs(limit=100)
        if str(r.get("status") or "").lower() == "failed"
    ]'''

if old not in updated:
    raise SystemExit("Could not locate failure-history filter.")

updated = updated.replace(old, new, 1)


# -------------------------------------------------
# 2. Make storage backend operations selectable
# -------------------------------------------------

old = '''        st.dataframe(
            bdf_display,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.caption(
            "No storage operations logged yet - run a pipeline in Pipeline Studio."
        )'''

new = '''        st.dataframe(
            bdf_display,
            use_container_width=True,
            hide_index=True,
        )

        # Select an individual backend operation for detailed inspection.
        event_options = {}

        for index, event in enumerate(backend_events):
            event_time = time.strftime(
                "%Y-%m-%d %H:%M:%S",
                time.localtime(float(event.get("ts") or 0)),
            )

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
        )'''

if old not in updated:
    raise SystemExit("Could not locate storage history display.")

updated = updated.replace(old, new, 1)


# -------------------------------------------------
# 3. Make the run timeline include all recent records
# -------------------------------------------------

old = '''    if runs:
        run_ids = [r["run_id"] for r in runs]

        selected = st.selectbox(
            "Select a run to inspect",
            run_ids,
            key="monitor_timeline_run",
        )

        events = history.get_events(selected)

        if events:
            for e in events:
                ts = (
                    pd.to_datetime(e["ts"], unit="s")
                    .strftime("%H:%M:%S")
                )

                st.write(
                    f"`{ts}` **[{e['stage']}]** {e['message']}"
                )
        else:
            st.caption(
                "No timeline events were logged for this run."
            )
    else:
        st.caption("No runs yet.")'''

new = '''    # Timeline is an investigation tool, so it includes older executions
    # rather than being restricted to the monitoring-period filter.
    timeline_runs = history.get_runs(limit=100)

    if timeline_runs:
        timeline_options = {}

        for item in timeline_runs:
            rid = str(item.get("run_id") or "")
            dataset = str(item.get("dataset") or "Unknown")
            status = str(item.get("status") or "unknown").upper()

            try:
                date_text = time.strftime(
                    "%Y-%m-%d %H:%M",
                    time.localtime(float(item.get("started_at") or 0)),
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
            with st.expander("Execution metadata"):
                st.json(selected_timeline_summary)

        events = history.get_events(selected_id)

        if events:
            timeline_rows = []

            for event in events:
                try:
                    timestamp = time.strftime(
                        "%Y-%m-%d %H:%M:%S",
                        time.localtime(float(event.get("ts") or 0)),
                    )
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
        st.caption("No runs yet.")'''

if old not in updated:
    raise SystemExit("Could not locate Run Timeline implementation.")

updated = updated.replace(old, new, 1)


# -------------------------------------------------
# Backup, save and compile
# -------------------------------------------------

backup = p.with_name(
    p.name + ".before_monitor_history_selection_" +
    time.strftime("%Y%m%d_%H%M%S")
)

shutil.copy2(p, backup)

try:
    p.write_text(updated, encoding="utf-8")
    py_compile.compile(str(p), doraise=True)
except Exception:
    shutil.copy2(backup, p)
    raise

print("MONITOR HISTORY UPDATE SUCCESSFUL")
print("Backup:", backup)
print("Python compilation: PASSED")
