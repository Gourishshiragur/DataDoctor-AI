"""monitoring/alerts.py — derives alert-worthy conditions from recent run history,
for display on the Monitor page. Pure functions over database/history.py data —
no external alerting service required (structured so Slack/email/webhook senders
could be plugged in later without touching callers)."""
from __future__ import annotations

from database import history


def _summary(run):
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
                r"Databricks Job submitted independently\\s*-\\s*run_id\\s+([0-9]+)",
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


def health_summary() -> dict:
    runs = history.get_runs(limit=50)
    total = len(runs)
    succeeded = len([r for r in runs if r["status"] == "success"])
    failed = len([r for r in runs if r["status"] == "failed"])
    return {
        "total_runs": total,
        "succeeded": succeeded,
        "failed": failed,
        "success_rate": round((succeeded / total * 100), 1) if total else 100.0,
    }
