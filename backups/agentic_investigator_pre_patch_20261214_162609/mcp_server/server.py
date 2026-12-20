import json
import re
from typing import Any

from mcp.server import MCPServer
from database import history
import dbx_enterprise.jobs as dbx_jobs


mcp = MCPServer(
    "DataDoctorAI",
    instructions=(
        "Read-only DataDoctorAI data engineering assistant. "
        "Inspect pipeline executions, execution events and Databricks job "
        "status/output. Never claim an incident is confirmed without checking "
        "the live Databricks status when available. Do not perform write actions."
    ),
)

FAILURE_STATES = {
    "failed", "failure", "error", "timeout", "timed_out",
    "timedout", "internal_error", "canceled", "cancelled",
    "stale_run_reconciled",
}

SAFE_SUMMARY_FIELDS = {
    "engine", "backend", "dbx_run_id", "databricks_run_id",
    "mode", "dataset",
    "notebook_path", "explain", "submission_state", "result_state",
    "life_cycle_state", "databricks_run_page_url", "results_hydrated",
    "classification", "repairable", "reason",
}

SENSITIVE_KEYS = {
    "token", "access_token", "password", "secret", "client_secret",
    "authorization", "credential", "credentials",
}


def _summary(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except (ValueError, TypeError):
            return {}
    return {}


def _redact(value: str) -> str:
    value = re.sub(
        r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+",
        r"\1[REDACTED]",
        value,
    )
    value = re.sub(
        r"\bdapi[A-Za-z0-9]{20,}\b",
        "[REDACTED_DATABRICKS_TOKEN]",
        value,
    )
    value = re.sub(
        r"(?i)(token|password|secret|authorization)(\s*[=:]\s*)[^\s,;]+",
        r"\1\2[REDACTED]",
        value,
    )
    return value


def _safe(value: Any, depth: int = 0) -> Any:
    if depth > 6:
        return "[maximum nesting reached]"

    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            key_text = str(key)
            if any(secret in key_text.lower() for secret in SENSITIVE_KEYS):
                continue
            result[key_text] = _safe(item, depth + 1)
        return result

    if isinstance(value, (list, tuple)):
        return [_safe(item, depth + 1) for item in value[:30]]

    if isinstance(value, str):
        return _redact(value[:12000])

    if value is None or isinstance(value, (bool, int, float)):
        return value

    return _redact(str(value)[:2000])


def _get_run(run_id: str) -> tuple[dict, dict]:
    run_id = str(run_id).strip()
    if not run_id or len(run_id) > 128:
        raise ValueError("A valid local execution run_id is required.")

    record = history.get_run(run_id)
    if not record:
        raise ValueError(f"Execution {run_id!r} was not found.")

    record = dict(record)
    summary = _summary(record.get("summary"))
    return record, summary


def _databricks_reference(run_id: str) -> tuple[str, str]:
    record, summary = _get_run(run_id)

    backend = str(
        summary.get("backend") or summary.get("engine") or ""
    ).lower()

    if backend != "databricks":
        raise ValueError(
            "This execution is not recorded as a Databricks execution."
        )

    dbx_run_id = str(
        summary.get("databricks_run_id")
        or summary.get("dbx_run_id")
        or ""
    ).strip()
    if not dbx_run_id:
        raise ValueError("No Databricks run ID is recorded for this execution.")

    mode = str(summary.get("mode") or "").lower()
    if mode not in {"demo", "enterprise"}:
        raise ValueError("The recorded Databricks workspace mode is invalid.")

    return dbx_run_id, mode


def _bounded_json(payload: Any, max_chars: int = 12000) -> Any:
    safe_payload = _safe(payload)
    encoded = json.dumps(safe_payload, ensure_ascii=False, default=str)

    if len(encoded) <= max_chars:
        return safe_payload

    return {
        "truncated": True,
        "preview": encoded[:max_chars],
        "original_characters": len(encoded),
    }


@mcp.tool()
def list_recent_pipeline_runs(limit: int = 20) -> dict:
    """List recent pipeline executions and their recorded status."""
    limit = max(1, min(int(limit), 100))
    runs = history.get_runs(limit=limit) or []

    result = []
    for run in runs:
        item = dict(run)
        summary = _summary(item.get("summary"))

        result.append({
            "run_id": item.get("run_id"),
            "dataset": item.get("dataset"),
            "started_at": item.get("started_at"),
            "finished_at": item.get("finished_at"),
            "status": item.get("status"),
            "summary": {
                key: summary[key]
                for key in SAFE_SUMMARY_FIELDS
                if key in summary
            },
        })

    return _bounded_json({"count": len(result), "runs": result})


@mcp.tool()
def list_pipeline_incidents(limit: int = 50) -> dict:
    """List executions with recorded failure or timeout indicators.

    These are candidates from local history, not independently confirmed
    live Databricks failures. Use get_databricks_job_status to verify.
    """
    limit = max(1, min(int(limit), 100))
    runs = history.get_runs(limit=limit) or []

    incidents = []
    for run in runs:
        item = dict(run)
        summary = _summary(item.get("summary"))

        local_status = str(item.get("status") or "").lower()
        result_state = str(
            summary.get("databricks_result_state")
            or summary.get("result_state")
            or ""
        ).lower()
        lifecycle = str(
            summary.get("databricks_lifecycle_state")
            or summary.get("life_cycle_state")
            or ""
        ).lower()

        if not any(
            state in FAILURE_STATES
            for state in (local_status, result_state, lifecycle)
        ):
            continue

        incidents.append({
            "run_id": item.get("run_id"),
            "dataset": item.get("dataset"),
            "status": item.get("status"),
            "result_state": summary.get("result_state"),
            "life_cycle_state": summary.get("life_cycle_state"),
            "dbx_run_id": summary.get("dbx_run_id"),
            "mode": summary.get("mode"),
            "verification": "Not live-verified",
        })

    return _bounded_json({
        "count": len(incidents),
        "incidents": incidents,
        "notice": "Check live Databricks status before classifying an incident.",
    })


@mcp.tool()
def get_execution_details(run_id: str) -> dict:
    """Get execution metadata, pipeline events and storage backend events."""
    record, summary = _get_run(run_id)

    events = history.get_events(run_id) or []
    backend_events = history.get_backend_events(
        run_id=run_id,
        limit=100,
    ) or []

    return _bounded_json({
        "execution": {
            key: record.get(key)
            for key in (
                "run_id", "dataset", "started_at",
                "finished_at", "status",
            )
        },
        "summary": summary,
        "events": events,
        "backend_events": backend_events,
    })


@mcp.tool()
def get_databricks_job_status(run_id: str) -> dict:
    """Check live Databricks job status using a local DataDoctorAI run ID."""
    dbx_run_id, mode = _databricks_reference(run_id)

    try:
        status = dbx_jobs.get_run_status(dbx_run_id, mode=mode)
    except Exception as exc:
        raise RuntimeError(
            "Databricks status lookup failed: " + _redact(str(exc))
        ) from None

    return _bounded_json({
        "local_run_id": run_id,
        "databricks_run_id": dbx_run_id,
        "workspace_mode": mode,
        "live_status": status,
    })


@mcp.tool()
def get_databricks_job_output(
    run_id: str,
    max_chars: int = 8000,
) -> dict:
    """Retrieve sanitized Databricks notebook output for a recorded execution."""
    dbx_run_id, mode = _databricks_reference(run_id)
    max_chars = max(1000, min(int(max_chars), 20000))

    try:
        output = dbx_jobs.get_run_output(dbx_run_id, mode=mode)
    except Exception as exc:
        raise RuntimeError(
            "Databricks output lookup failed: " + _redact(str(exc))
        ) from None

    return _bounded_json({
        "local_run_id": run_id,
        "databricks_run_id": dbx_run_id,
        "workspace_mode": mode,
        "output": output,
    }, max_chars=max_chars)


if __name__ == "__main__":
    mcp.run()
