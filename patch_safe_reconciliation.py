from pathlib import Path
import shutil
import time
import py_compile

p = Path("database/history.py")
original = p.read_text(encoding="utf-8-sig")

start = original.find("def reconcile_stale_runs(")
end = original.find("\ndef get_runs(", start)

if start < 0 or end < 0:
    raise SystemExit("Could not locate reconciliation function. Nothing changed.")

replacement = '''def reconcile_stale_runs(max_running_seconds: int = 900) -> int:
    """
    Reconcile abandoned LOCAL executions only.

    Databricks executions must be finalized using their authoritative
    Databricks lifecycle state, never a local Streamlit timeout.
    Existing execution metadata is preserved.
    """
    cutoff = time.time() - max(1, int(max_running_seconds))
    con = _conn()
    changed = 0

    try:
        rows = con.execute(
            """
            SELECT run_id, summary
            FROM runs
            WHERE status = 'running'
              AND finished_at IS NULL
              AND started_at < ?
            """,
            (cutoff,),
        ).fetchall()

        for run_id, raw_summary in rows:
            try:
                summary = json.loads(raw_summary or "{}")
            except (TypeError, ValueError):
                summary = {
                    "previous_summary_text": str(raw_summary or "")[:2000]
                }

            if not isinstance(summary, dict):
                summary = {"previous_summary": summary}

            engine = str(summary.get("engine") or "").lower()
            backend = str(summary.get("backend") or "").lower()
            remote_id = str(summary.get("dbx_run_id") or "").strip()

            # Also inspect durable events. Submission workers record the
            # Databricks identity here, independently of Streamlit state.
            events = con.execute(
                """
                SELECT message FROM events
                WHERE run_id = ?
                ORDER BY ts DESC
                LIMIT 50
                """,
                (run_id,),
            ).fetchall()

            event_text = [
                str(item[0] or "").lower()
                for item in events
            ]

            has_databricks_submission = any(
                "databricks submission started" in message
                or "databricks job submitted independently" in message
                for message in event_text
            )

            is_databricks = (
                engine == "databricks"
                or backend == "databricks"
                or bool(remote_id)
                or has_databricks_submission
            )

            # Do not infer a Databricks failure from a local timeout.
            if is_databricks:
                continue

            # Preserve all existing metadata when recording a local timeout.
            summary["reason"] = "stale_run_reconciled"
            summary["message"] = (
                "Local execution did not report completion within the "
                "reconciliation window. This is not proof of a data failure."
            )
            summary["classification"] = "local_execution_timeout"
            summary["repairable"] = False

            cur = con.execute(
                """
                UPDATE runs
                SET finished_at = ?, status = 'failed', summary = ?
                WHERE run_id = ?
                  AND status = 'running'
                  AND finished_at IS NULL
                """,
                (
                    time.time(),
                    json.dumps(summary),
                    run_id,
                ),
            )
            changed += cur.rowcount

        con.commit()

    except Exception:
        con.rollback()
        raise

    finally:
        con.close()

    return changed

'''

backup = p.with_name(
    p.name + ".before_safe_reconciliation_" +
    time.strftime("%Y%m%d_%H%M%S")
)
shutil.copy2(p, backup)

updated = original[:start] + replacement + original[end:]
p.write_text(updated, encoding="utf-8")

try:
    py_compile.compile(str(p), doraise=True)
except Exception:
    shutil.copy2(backup, p)
    raise

print("SAFE RECONCILIATION PATCH SUCCESSFUL")
print("Backup:", backup)
print("Python compilation: PASSED")
