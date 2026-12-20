"""
database/history.py
--------------------
Lightweight append-only history store for:
- pipeline run events (used by Monitor + Replay pages)
- lineage events (used by lineage graph on Dashboard/PipelineStudio)
- quality check results (used by Monitor)
- repair actions taken by the self-healing engine

Backed by SQLite (database/history.db) so it works with zero setup and survives restarts.
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = ROOT_DIR / "database" / "history.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    dataset TEXT,
    started_at REAL,
    finished_at REAL,
    status TEXT,
    summary TEXT
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    ts REAL,
    stage TEXT,
    level TEXT,
    message TEXT
);
CREATE TABLE IF NOT EXISTS lineage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    ts REAL,
    source_layer TEXT,
    source_table TEXT,
    target_layer TEXT,
    target_table TEXT,
    transform TEXT
);
CREATE TABLE IF NOT EXISTS quality_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    ts REAL,
    check_name TEXT,
    layer TEXT,
    passed INTEGER,
    details TEXT
);
CREATE TABLE IF NOT EXISTS repairs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    ts REAL,
    column_name TEXT,
    issue TEXT,
    action TEXT,
    rows_affected INTEGER,
    source TEXT
);
CREATE TABLE IF NOT EXISTS backend_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    ts REAL,
    layer TEXT,
    table_name TEXT,
    requested_backend TEXT,
    actual_backend TEXT,
    fallback INTEGER,
    reason TEXT
);
CREATE TABLE IF NOT EXISTS datasets (
    dataset_id TEXT PRIMARY KEY,
    name TEXT,
    source TEXT,
    original_filename TEXT,
    file_path TEXT,
    row_count INTEGER,
    byte_size INTEGER,
    checksum TEXT,
    registered_at REAL
);
CREATE TABLE IF NOT EXISTS notebook_versions (
    version_id TEXT PRIMARY KEY,
    dataset_id TEXT,
    source_type TEXT,
    content TEXT,
    workspace_path TEXT,
    mode TEXT,
    deployed_at REAL,
    deployed_by TEXT
);

CREATE TABLE IF NOT EXISTS repair_proposals (
    approval_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    dataset TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    proposal_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    decided_at REAL,
    decided_by TEXT,
    decision_reason TEXT,
    executed_at REAL,
    execution_summary TEXT
);
CREATE INDEX IF NOT EXISTS idx_repair_proposals_status
ON repair_proposals(status, created_at);
CREATE INDEX IF NOT EXISTS idx_repair_proposals_run
ON repair_proposals(run_id);
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL,
    actor TEXT,
    action TEXT,
    target TEXT,
    details TEXT
);
"""


def _conn():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB_PATH))
    con.executescript(SCHEMA)
    return con


def new_run(dataset: str) -> str:
    run_id = str(uuid.uuid4())[:8]
    con = _conn()
    con.execute(
        "INSERT INTO runs (run_id, dataset, started_at, status, summary) VALUES (?,?,?,?,?)",
        (run_id, dataset, time.time(), "running", ""),
    )
    con.commit()
    con.close()
    return run_id



def update_run_summary(run_id: str, summary: dict):
    """Persist metadata while a pipeline is still running."""
    con = _conn()
    con.execute(
        "UPDATE runs SET summary=? WHERE run_id=?",
        (json.dumps(summary or {}), run_id),
    )
    con.commit()
    con.close()



def mark_running(run_id: str, summary: dict):
    """Persist the transition from submission to an active Databricks run."""
    con = _conn()
    con.execute(
        "UPDATE runs SET status=?, summary=? WHERE run_id=?",
        ("running", json.dumps(summary or {}), run_id),
    )
    con.commit()
    con.close()


def finish_run(run_id: str, status: str, summary: dict):
    con = _conn()
    con.execute(
        "UPDATE runs SET finished_at=?, status=?, summary=? WHERE run_id=?",
        (time.time(), status, json.dumps(summary), run_id),
    )
    con.commit()
    con.close()


def log_event(run_id: str, stage: str, message: str, level: str = "info"):
    con = _conn()
    con.execute(
        "INSERT INTO events (run_id, ts, stage, level, message) VALUES (?,?,?,?,?)",
        (run_id, time.time(), stage, level, message),
    )
    con.commit()
    con.close()


def log_lineage(run_id: str, source_layer: str, source_table: str, target_layer: str, target_table: str, transform: str):
    con = _conn()
    con.execute(
        "INSERT INTO lineage (run_id, ts, source_layer, source_table, target_layer, target_table, transform) VALUES (?,?,?,?,?,?,?)",
        (run_id, time.time(), source_layer, source_table, target_layer, target_table, transform),
    )
    con.commit()
    con.close()


def log_quality_check(run_id: str, check_name: str, layer: str, passed: bool, details: dict):
    con = _conn()
    con.execute(
        "INSERT INTO quality_checks (run_id, ts, check_name, layer, passed, details) VALUES (?,?,?,?,?,?)",
        (run_id, time.time(), check_name, layer, int(passed), json.dumps(details)),
    )
    con.commit()
    con.close()


def log_repair(run_id: str, column_name: str, issue: str, action: str, rows_affected: int, source: str):
    con = _conn()
    con.execute(
        "INSERT INTO repairs (run_id, ts, column_name, issue, action, rows_affected, source) VALUES (?,?,?,?,?,?,?)",
        (run_id, time.time(), column_name, issue, action, rows_affected, source),
    )
    con.commit()
    con.close()


def log_backend_event(run_id: str, layer: str, table_name: str, requested_backend: str,
                       actual_backend: str, fallback: bool, reason: str = ""):
    con = _conn()
    con.execute(
        "INSERT INTO backend_events (run_id, ts, layer, table_name, requested_backend, "
        "actual_backend, fallback, reason) VALUES (?,?,?,?,?,?,?,?)",
        (run_id, time.time(), layer, table_name, requested_backend, actual_backend, int(fallback), reason),
    )
    con.commit()
    con.close()


def get_backend_events(run_id: Optional[str] = None, limit: int = 200):
    con = _conn()
    if run_id:
        rows = con.execute(
            "SELECT run_id, ts, layer, table_name, requested_backend, actual_backend, fallback, reason "
            "FROM backend_events WHERE run_id=? ORDER BY ts ASC", (run_id,),
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT run_id, ts, layer, table_name, requested_backend, actual_backend, fallback, reason "
            "FROM backend_events ORDER BY ts DESC LIMIT ?", (limit,),
        ).fetchall()
    con.close()
    cols = ["run_id", "ts", "layer", "table_name", "requested_backend", "actual_backend", "fallback", "reason"]
    out = [dict(zip(cols, r)) for r in rows]
    for d in out:
        d["fallback"] = bool(d["fallback"])
    return out



def reconcile_stale_runs(max_running_seconds: int = 900) -> int:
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


def get_runs(limit: int = 50, dataset: str | None = None):
    con = _conn()
    query = "SELECT run_id, dataset, started_at, finished_at, status, summary FROM runs"
    params = []

    if dataset:
        query += " WHERE LOWER(dataset) = LOWER(?)"
        params.append(dataset.strip())

    query += " ORDER BY started_at DESC LIMIT ?"
    params.append(max(1, min(int(limit), 100)))

    rows = con.execute(query, params).fetchall()
    con.close()
    cols = ["run_id", "dataset", "started_at", "finished_at", "status", "summary"]
    return [dict(zip(cols, r)) for r in rows]


def get_run(run_id: str) -> Optional[dict]:
    con = _conn()
    row = con.execute(
        "SELECT run_id, dataset, started_at, finished_at, status, summary FROM runs WHERE run_id=?",
        (run_id,),
    ).fetchone()
    con.close()
    if not row:
        return None
    cols = ["run_id", "dataset", "started_at", "finished_at", "status", "summary"]
    return dict(zip(cols, row))


def get_events(run_id: str):
    con = _conn()
    rows = con.execute(
        "SELECT ts, stage, level, message FROM events WHERE run_id=? ORDER BY ts ASC", (run_id,)
    ).fetchall()
    con.close()
    return [dict(zip(["ts", "stage", "level", "message"], r)) for r in rows]


def get_lineage(run_id: Optional[str] = None):
    con = _conn()
    if run_id:
        rows = con.execute(
            "SELECT source_layer, source_table, target_layer, target_table, transform FROM lineage WHERE run_id=?",
            (run_id,),
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT source_layer, source_table, target_layer, target_table, transform FROM lineage ORDER BY ts DESC LIMIT 200"
        ).fetchall()
    con.close()
    cols = ["source_layer", "source_table", "target_layer", "target_table", "transform"]
    return [dict(zip(cols, r)) for r in rows]


def get_quality_checks(run_id: str):
    con = _conn()
    rows = con.execute(
        "SELECT check_name, layer, passed, details FROM quality_checks WHERE run_id=?", (run_id,)
    ).fetchall()
    con.close()
    out = []
    for r in rows:
        d = dict(zip(["check_name", "layer", "passed", "details"], r))
        d["passed"] = bool(d["passed"])
        d["details"] = json.loads(d["details"]) if d["details"] else {}
        out.append(d)
    return out



def get_dataset_quality_checks(dataset: str, limit: int = 100):
    """Return recent quality checks scoped to one dataset."""
    dataset = str(dataset or "").strip()
    if not dataset:
        return []

    con = _conn()
    rows = con.execute(
        """
        SELECT q.run_id, r.dataset, r.started_at, q.ts,
               q.check_name, q.layer, q.passed, q.details
        FROM quality_checks q
        INNER JOIN runs r ON r.run_id = q.run_id
        WHERE LOWER(r.dataset) = LOWER(?)
        ORDER BY q.ts DESC
        LIMIT ?
        """,
        (dataset, max(1, min(int(limit), 500))),
    ).fetchall()
    con.close()

    cols = [
        "run_id", "dataset", "started_at", "ts",
        "check_name", "layer", "passed", "details"
    ]
    result = []
    for row in rows:
        item = dict(zip(cols, row))
        item["passed"] = bool(item["passed"])
        item["details"] = json.loads(item["details"]) if item["details"] else {}
        result.append(item)

    return result


def get_repairs(run_id: Optional[str] = None):
    con = _conn()
    if run_id:
        rows = con.execute(
            "SELECT column_name, issue, action, rows_affected, source FROM repairs WHERE run_id=?", (run_id,)
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT column_name, issue, action, rows_affected, source FROM repairs ORDER BY ts DESC LIMIT 200"
        ).fetchall()
    con.close()
    cols = ["column_name", "issue", "action", "rows_affected", "source"]
    return [dict(zip(cols, r)) for r in rows]


# ---------------------------------------------------------------------------
# Storage Manager metadata â€” dataset registry, notebook version history, audit log.
# Phase 1 of the roadmap: uploads land here first (via storage/manager.py), and
# everything downstream (Databricks Volume upload, job submission) reads FROM this
# registry instead of re-serializing an in-memory DataFrame each time. This is what
# makes "rerun without re-upload" and "dataset history" possible.
# ---------------------------------------------------------------------------

def register_dataset(dataset_id: str, name: str, source: str, original_filename: str,
                      file_path: str, row_count: int, byte_size: int, checksum: str) -> None:
    con = _conn()
    con.execute(
        "INSERT INTO datasets (dataset_id, name, source, original_filename, file_path, "
        "row_count, byte_size, checksum, registered_at) VALUES (?,?,?,?,?,?,?,?,?)",
        (dataset_id, name, source, original_filename, file_path, row_count, byte_size, checksum, time.time()),
    )
    con.commit()
    con.close()


def get_dataset(dataset_id: str) -> Optional[dict]:
    con = _conn()
    row = con.execute(
        "SELECT dataset_id, name, source, original_filename, file_path, row_count, byte_size, "
        "checksum, registered_at FROM datasets WHERE dataset_id=?", (dataset_id,),
    ).fetchone()
    con.close()
    if not row:
        return None
    cols = ["dataset_id", "name", "source", "original_filename", "file_path", "row_count",
            "byte_size", "checksum", "registered_at"]
    return dict(zip(cols, row))


def list_datasets(limit: int = 50) -> list[dict]:
    con = _conn()
    rows = con.execute(
        "SELECT dataset_id, name, source, original_filename, file_path, row_count, byte_size, "
        "checksum, registered_at FROM datasets ORDER BY registered_at DESC LIMIT ?", (limit,),
    ).fetchall()
    con.close()
    cols = ["dataset_id", "name", "source", "original_filename", "file_path", "row_count",
            "byte_size", "checksum", "registered_at"]
    return [dict(zip(cols, r)) for r in rows]


def save_notebook_version(version_id: str, dataset_id: Optional[str], source_type: str, content: str,
                           workspace_path: str, mode: str, deployed_by: str = "local-user") -> None:
    con = _conn()
    con.execute(
        "INSERT INTO notebook_versions (version_id, dataset_id, source_type, content, workspace_path, "
        "mode, deployed_at, deployed_by) VALUES (?,?,?,?,?,?,?,?)",
        (version_id, dataset_id, source_type, content, workspace_path, mode, time.time(), deployed_by),
    )
    con.commit()
    con.close()


def list_notebook_versions(dataset_id: Optional[str] = None, limit: int = 50) -> list[dict]:
    con = _conn()
    if dataset_id:
        rows = con.execute(
            "SELECT version_id, dataset_id, source_type, workspace_path, mode, deployed_at, deployed_by "
            "FROM notebook_versions WHERE dataset_id=? ORDER BY deployed_at DESC LIMIT ?", (dataset_id, limit),
        ).fetchall()
    else:
        rows = con.execute(
            "SELECT version_id, dataset_id, source_type, workspace_path, mode, deployed_at, deployed_by "
            "FROM notebook_versions ORDER BY deployed_at DESC LIMIT ?", (limit,),
        ).fetchall()
    con.close()
    cols = ["version_id", "dataset_id", "source_type", "workspace_path", "mode", "deployed_at", "deployed_by"]
    return [dict(zip(cols, r)) for r in rows]


def get_notebook_version_content(version_id: str) -> Optional[str]:
    con = _conn()
    row = con.execute("SELECT content FROM notebook_versions WHERE version_id=?", (version_id,)).fetchone()
    con.close()
    return row[0] if row else None


def log_audit(actor: str, action: str, target: str, details: Optional[dict] = None) -> None:
    con = _conn()
    con.execute(
        "INSERT INTO audit_log (ts, actor, action, target, details) VALUES (?,?,?,?,?)",
        (time.time(), actor, action, target, json.dumps(details or {})),
    )
    con.commit()
    con.close()


def list_audit_log(limit: int = 200) -> list[dict]:
    con = _conn()
    rows = con.execute(
        "SELECT ts, actor, action, target, details FROM audit_log ORDER BY ts DESC LIMIT ?", (limit,),
    ).fetchall()
    con.close()
    out = []
    for ts, actor, action, target, details in rows:
        out.append({"ts": ts, "actor": actor, "action": action, "target": target,
                    "details": json.loads(details) if details else {}})
    return out

# ---------------------------------------------------------------------------
# Human-approved repair proposals
# ---------------------------------------------------------------------------

def create_repair_proposal(run_id: str, dataset: str, proposal: dict) -> str:
    """Persist a repair proposal without changing pipeline data."""
    approval_id = str(uuid.uuid4())
    now = time.time()
    con = _conn()
    try:
        con.execute(
            """
            INSERT INTO repair_proposals
            (approval_id, run_id, dataset, status, proposal_json, created_at)
            VALUES (?, ?, ?, 'pending', ?, ?)
            """,
            (approval_id, run_id, dataset, json.dumps(proposal or {}, default=str), now),
        )
        con.execute(
            """
            INSERT INTO audit_log (ts, actor, action, target, details)
            VALUES (?, ?, ?, ?, ?)
            """,
            (now, "system", "repair_proposed", approval_id,
             json.dumps({"run_id": run_id, "dataset": dataset})),
        )
        con.commit()
        return approval_id
    finally:
        con.close()


def get_repair_proposal(approval_id: str) -> Optional[dict]:
    con = _conn()
    try:
        row = con.execute(
            """
            SELECT approval_id, run_id, dataset, status, proposal_json,
                   created_at, decided_at, decided_by, decision_reason,
                   executed_at, execution_summary
            FROM repair_proposals WHERE approval_id=?
            """,
            (approval_id,),
        ).fetchone()
        if not row:
            return None
        result = dict(zip(
            ["approval_id", "run_id", "dataset", "status", "proposal_json",
             "created_at", "decided_at", "decided_by", "decision_reason",
             "executed_at", "execution_summary"],
            row,
        ))
        result["proposal"] = json.loads(result["proposal_json"])
        del result["proposal_json"]
        if result["execution_summary"]:
            result["execution_summary"] = json.loads(result["execution_summary"])
        return result
    finally:
        con.close()


def list_repair_proposals(status: Optional[str] = None, run_id: Optional[str] = None,
                          limit: int = 100) -> list[dict]:
    clauses = []
    params = []
    if status:
        clauses.append("status=?")
        params.append(status)
    if run_id:
        clauses.append("run_id=?")
        params.append(run_id)

    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(max(1, min(int(limit), 500)))

    con = _conn()
    try:
        rows = con.execute(
            """
            SELECT approval_id, run_id, dataset, status, proposal_json,
                   created_at, decided_at, decided_by, decision_reason,
                   executed_at, execution_summary
            FROM repair_proposals
            """ + where + " ORDER BY created_at DESC LIMIT ?",
            params,
        ).fetchall()

        output = []
        for row in rows:
            item = dict(zip(
                ["approval_id", "run_id", "dataset", "status", "proposal_json",
                 "created_at", "decided_at", "decided_by", "decision_reason",
                 "executed_at", "execution_summary"],
                row,
            ))
            item["proposal"] = json.loads(item.pop("proposal_json"))
            if item["execution_summary"]:
                item["execution_summary"] = json.loads(item["execution_summary"])
            output.append(item)
        return output
    finally:
        con.close()


def decide_repair_proposal(approval_id: str, decision: str, decided_by: str,
                           reason: str = "") -> bool:
    """Approve or reject a pending proposal exactly once."""
    decision = str(decision).strip().lower()
    if decision not in {"approved", "rejected"}:
        raise ValueError("Decision must be 'approved' or 'rejected'.")

    actor = str(decided_by or "").strip()
    if not actor:
        raise ValueError("A decision-maker identity is required.")

    now = time.time()
    con = _conn()
    try:
        con.execute("BEGIN IMMEDIATE")
        cursor = con.execute(
            """
            UPDATE repair_proposals
            SET status=?, decided_at=?, decided_by=?, decision_reason=?
            WHERE approval_id=? AND status='pending'
            """,
            (decision, now, actor, str(reason or ""), approval_id),
        )
        if cursor.rowcount == 1:
            con.execute(
                """
                INSERT INTO audit_log (ts, actor, action, target, details)
                VALUES (?, ?, ?, ?, ?)
                """,
                (now, actor, "repair_" + decision, approval_id,
                 json.dumps({"reason": str(reason or "")})),
            )
        con.commit()
        return cursor.rowcount == 1
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def claim_repair_execution(approval_id: str, actor: str = "system") -> bool:
    """Atomically claim an approved repair for a single executor."""
    approval_id = str(approval_id).strip()
    if not approval_id:
        raise ValueError("approval_id is required")

    now = time.time()
    con = _conn()
    try:
        con.execute("BEGIN IMMEDIATE")
        cursor = con.execute(
            """
            UPDATE repair_proposals
            SET status='executing'
            WHERE approval_id=? AND status='approved'
            """,
            (approval_id,),
        )
        if cursor.rowcount == 1:
            con.execute(
                """
                INSERT INTO audit_log (ts, actor, action, target, details)
                VALUES (?, ?, ?, ?, ?)
                """,
                (now, actor, "repair_execution_started", approval_id, "{}"),
            )
        con.commit()
        return cursor.rowcount == 1
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def finish_repair_proposal(approval_id: str, success: bool,
                           execution_summary: Optional[dict] = None) -> bool:
    """Finish a repair only when its execution has been claimed."""
    status = "executed" if success else "failed"
    now = time.time()
    con = _conn()
    try:
        con.execute("BEGIN IMMEDIATE")
        cursor = con.execute(
            """
            UPDATE repair_proposals
            SET status=?, executed_at=?, execution_summary=?
            WHERE approval_id=? AND status='executing'
            """,
            (status, now, json.dumps(execution_summary or {}, default=str), approval_id),
        )
        if cursor.rowcount == 1:
            con.execute(
                """
                INSERT INTO audit_log (ts, actor, action, target, details)
                VALUES (?, ?, ?, ?, ?)
                """,
                (now, "system", "repair_" + status, approval_id,
                 json.dumps(execution_summary or {}, default=str)),
            )
        con.commit()
        return cursor.rowcount == 1
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()
