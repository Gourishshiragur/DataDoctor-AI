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
    "engine", "backend", "storage_backend", "actual_backend",
    "backend_selection_reason", "dbx_run_id", "databricks_run_id",
    "execution_backend", "mode", "dataset", "error", "submission_error",
    "bronze_rows", "silver_rows", "gold_rows", "quality_score",
    "notebook_path", "explain", "submission_state", "result_state",
    "life_cycle_state", "databricks_lifecycle_state", "databricks_result_state",
    "databricks_run_page_url", "results_hydrated",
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
def list_recent_pipeline_runs(limit: int = 20, dataset: str | None = None) -> dict:
    """List recent pipeline executions, optionally filtered by dataset."""
    limit = max(1, min(int(limit), 100))
    dataset = dataset.strip()[:200] if isinstance(dataset, str) and dataset.strip() else None
    runs = history.get_runs(limit=limit, dataset=dataset) or []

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
def list_pipeline_incidents(limit: int = 50, dataset: str | None = None) -> dict:
    """List executions with recorded failure or timeout indicators.

    These are candidates from local history, not independently confirmed
    live Databricks failures. Use get_databricks_job_status to verify.
    """
    limit = max(1, min(int(limit), 100))
    dataset = dataset.strip()[:200] if isinstance(dataset, str) and dataset.strip() else None
    runs = history.get_runs(limit=limit, dataset=dataset) or []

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
            "dbx_run_id": summary.get("dbx_run_id") or summary.get("databricks_run_id"),
            "mode": summary.get("mode"),
            "error": summary.get("error") or summary.get("submission_error"),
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

    # These are all read-only history lookups. Keeping quality, repairs and
    # lineage alongside execution events gives the investigator a fuller evidence set.
    quality_checks = history.get_quality_checks(run_id) or []
    repairs = history.get_repairs(run_id) or []
    lineage = history.get_lineage(run_id) or []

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
        "quality_checks": quality_checks,
        "repairs": repairs,
        "lineage": lineage,
    })

@mcp.tool()
def get_data_quality_summary(run_id: str) -> dict:
    """Summarize recorded data-quality checks and repairs for one execution."""
    record, summary = _get_run(run_id)

    checks = history.get_quality_checks(run_id) or []
    repairs = history.get_repairs(run_id) or []

    passed = sum(1 for check in checks if check.get("passed"))
    failed = sum(1 for check in checks if not check.get("passed"))

    quality_score = (
        round(100 * passed / len(checks), 2)
        if checks else None
    )

    failed_checks = [
        {
            "check_name": check.get("check_name"),
            "layer": check.get("layer"),
            "details": check.get("details") or {},
        }
        for check in checks
        if not check.get("passed")
    ]

    return _bounded_json({
        "run_id": run_id,
        "dataset": record.get("dataset"),
        "execution_status": record.get("status"),
        "quality": {
            "checks_recorded": len(checks),
            "passed": passed,
            "failed": failed,
            "score": quality_score,
            "coverage_available": bool(checks),
            "failed_checks": failed_checks,
        },
        "repairs": repairs,
        "recorded_quality_score": summary.get("quality_score"),
        "notice": (
            "Score is calculated from recorded checks, not a complete "
            "measurement of overall dataset quality."
        ),
    })

@mcp.tool()
def get_dataset_quality_history(dataset: str, limit: int = 100) -> dict:
    """Summarize recent recorded quality checks for one dataset."""
    dataset = str(dataset or "").strip()[:200]
    if not dataset:
        raise ValueError("Dataset is required.")

    checks = history.get_dataset_quality_checks(dataset, limit=limit) or []
    passed = sum(1 for check in checks if check.get("passed"))
    failed = len(checks) - passed

    by_layer = {}
    for check in checks:
        layer = str(check.get("layer") or "unknown").lower()
        stats = by_layer.setdefault(layer, {"checks": 0, "passed": 0, "failed": 0})
        stats["checks"] += 1
        stats["passed" if check.get("passed") else "failed"] += 1

    return _bounded_json({
        "dataset": dataset,
        "checks_recorded": len(checks),
        "passed": passed,
        "failed": failed,
        "score": round(100 * passed / len(checks), 2) if checks else None,
        "coverage_available": bool(checks),
        "by_layer": by_layer,
        "recent_checks": checks[:30],
        "notice": "Only recorded quality checks are included; missing checks do not imply success."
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



@mcp.tool()
def get_ingestion_queue_status() -> dict:
    """Read ingestion event totals grouped by state and source; does not modify the queue."""
    from ingestion import event_store

    return _bounded_json(event_store.get_stats())


@mcp.tool()
def list_ingestion_events(
    status: str = "",
    dataset: str = "",
    limit: int = 25,
) -> dict:
    """List event metadata and failure messages without returning payload values or PII."""
    from ingestion import event_store

    status = str(status or "").strip().lower()
    dataset = str(dataset or "").strip()
    limit = max(1, min(int(limit), 100))
    allowed_statuses = {"", "pending", "processing", "processed", "failed"}
    if status not in allowed_statuses:
        raise ValueError("Unsupported ingestion status filter.")
    if len(dataset) > 100 or any(ord(char) < 32 for char in dataset):
        raise ValueError("Invalid dataset filter.")

    clauses = []
    params = []
    if status:
        clauses.append("status=?")
        params.append(status)
    if dataset:
        clauses.append("dataset=?")
        params.append(dataset)
    where = " WHERE " + " AND ".join(clauses) if clauses else ""

    with event_store.connect() as con:
        rows = con.execute(
            "SELECT id, event_id, source, dataset, event_type, event_timestamp, "
            "schema_version, status, attempts, updated_at, batch_run_id, "
            "databricks_run_id, execution_backend, error "
            "FROM ingestion_events" + where + " ORDER BY id DESC LIMIT ?",
            [*params, limit],
        ).fetchall()

    return _bounded_json({
        "count": len(rows),
        "events": [dict(row) for row in rows],
        "privacy": "Payload field values are intentionally excluded.",
    })


@mcp.tool()
def list_available_tables(layer: str, dataset: str = "") -> dict:
    """List discoverable tables in one pipeline layer, optionally scoped to a dataset."""
    layer = str(layer or "").strip().lower()
    dataset = str(dataset or "").strip().lower()

    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError("Layer must be bronze, silver or gold.")

    from storage import router

    tables = router.list_tables(layer)
    if dataset:
        tables = [name for name in tables if str(name).strip().lower() == dataset]

    return _bounded_json({
        "layer": layer,
        "dataset": dataset or None,
        "count": len(tables),
        "tables": tables[:200],
    })


if __name__ == "__main__":
    mcp.run()
