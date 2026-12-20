from pathlib import Path
import shutil
import time
import py_compile

p = Path("ui/Monitor.py")
original = p.read_text(encoding="utf-8-sig")
updated = original

# 1. Add a safety guard before any repair processing.
old_start = '''def _repair_run(run):
    run_id = run["run_id"]
    dataset = run["dataset"]
    settings = load_settings()'''

new_start = '''def _repair_run(run):
    run_id = run["run_id"]
    dataset = run["dataset"]

    summary = _summary(run)
    reason = str(summary.get("reason") or "").lower()
    classification = str(summary.get("classification") or "").lower()

    if reason == "stale_run_reconciled" or classification == "local_execution_timeout":
        raise RuntimeError(
            "This execution timed out in local monitoring. Its actual "
            "Databricks outcome is unverified. Data repair is not appropriate "
            "until the original execution is reconciled."
        )

    if summary.get("repairable") is False:
        raise RuntimeError("This incident is explicitly marked as non-repairable.")

    settings = load_settings()'''

if updated.count(old_start) != 1:
    raise SystemExit("Could not uniquely locate repair function.")

updated = updated.replace(old_start, new_start, 1)

# 2. Remove the unsafe dataset-level fallback.
old_fallback = '''    if source_df is None:
        for layer in ("bronze", "silver"):
            try:
                if db.table_exists(layer, dataset):
                    source_df = db.read_table(layer, dataset)
                    source_layer = layer
                    break
            except Exception:
                pass

'''

if updated.count(old_fallback) != 1:
    raise SystemExit("Could not uniquely locate dataset-level fallback.")

updated = updated.replace(old_fallback, "", 1)

updated = updated.replace(
    "No materialized {dataset} data was found in Bronze/Silver. "
    "The failed run cannot be repaired because there is no real input data.",
    "No execution-scoped Bronze/Silver data was found for run "
    "{run_id} and dataset {dataset}. Dataset-level fallback is disabled "
    "to prevent repairing data from another execution.",
    1,
)

# 3. Separate unverified timeout records from repair candidates.
old_filter = '''    failed_runs = []
    for r in runs:
        if r.get("status") != "failed":
            continue

        summary = _summary(r)
        reason = str(summary.get("reason", "")).lower()

        # These are historical/system-created failures, not repairable
        # pipeline failures because no real pipeline execution/data exists.
        if reason.startswith("orphaned_"):
            continue

        failed_runs.append(r)
'''

new_filter = '''    failed_runs = []
    unverified_execution_runs = []

    for r in runs:
        if str(r.get("status") or "").lower() != "failed":
            continue

        summary = _summary(r)
        reason = str(summary.get("reason") or "").lower()
        classification = str(summary.get("classification") or "").lower()

        # Historical/system-created records are not repair incidents.
        if reason.startswith("orphaned_"):
            continue

        # A local monitoring timeout does not prove a data-quality failure.
        if (
            reason == "stale_run_reconciled"
            or classification == "local_execution_timeout"
        ):
            unverified_execution_runs.append(r)
            continue

        failed_runs.append(r)

    if unverified_execution_runs:
        st.warning(
            f"{len(unverified_execution_runs)} execution timeout(s) "
            "require reconciliation. They are not eligible for data repair."
        )

        with st.expander("Unverified execution timeouts", expanded=True):
            for timed_out in unverified_execution_runs:
                timed_id = str(timed_out.get("run_id") or "")
                timed_summary = _summary(timed_out)

                st.markdown(
                    f"**{timed_out.get('dataset', 'Unknown dataset')}** "
                    f"— run `{timed_id}`"
                )
                st.caption(
                    timed_summary.get(
                        "message",
                        "Execution outcome has not been verified."
                    )
                )

                try:
                    events = history.get_events(timed_id)
                    submission_events = [
                        str(event.get("message") or "")
                        for event in events
                        if (
                            "databricks job submitted independently"
                            in str(event.get("message") or "").lower()
                            or "databricks submission started"
                            in str(event.get("message") or "").lower()
                        )
                    ]

                    if submission_events:
                        st.code("\\\\n".join(submission_events))
                except Exception as exc:
                    st.caption(f"Execution event lookup unavailable: {exc}")

                st.divider()
'''

if updated.count(old_filter) != 1:
    raise SystemExit("Could not uniquely locate failed-run filter.")

updated = updated.replace(old_filter, new_filter, 1)

updated = updated.replace(
    'st.info("No failed runs available for repair.")',
    'st.info("No other confirmed failed runs are currently eligible for data repair.")',
    1,
)

# 4. Back up, write and compile.
backup = p.with_name(
    p.name + ".before_repair_safety_" + time.strftime("%Y%m%d_%H%M%S")
)
shutil.copy2(p, backup)

try:
    p.write_text(updated, encoding="utf-8")
    py_compile.compile(str(p), doraise=True)
except Exception:
    shutil.copy2(backup, p)
    raise

print("MONITOR REPAIR-SAFETY PATCH SUCCESSFUL")
print("Backup:", backup)
print("Python compilation: PASSED")
