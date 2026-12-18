import sqlite3
from contextlib import contextmanager
import json
import time
from pathlib import Path
from typing import Iterable

DB_PATH = (
    Path(__file__).resolve().parents[1]
    / "database"
    / "ingestion_events.sqlite3"
)


@contextmanager
def connect():
    """Open a SQLite connection and always close it after the transaction."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    con = sqlite3.connect(str(DB_PATH), timeout=30)
    try:
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=FULL")

        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def initialize():
    with connect() as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS ingestion_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL,
            source TEXT NOT NULL,
            dataset TEXT NOT NULL,
            event_type TEXT NOT NULL,
            event_timestamp TEXT NOT NULL,
            schema_version TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            received_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            batch_run_id TEXT,
            databricks_run_id TEXT,
            error TEXT,
            processed_at REAL,
            UNIQUE(source, event_id)
        );

        CREATE INDEX IF NOT EXISTS idx_ingestion_pending
        ON ingestion_events(status, dataset, id);

        CREATE INDEX IF NOT EXISTS idx_ingestion_source
        ON ingestion_events(source, received_at);
        """)

        # Migrate existing databases without deleting queued events.
        columns = {
            row[1]
            for row in con.execute("PRAGMA table_info(ingestion_events)")
        }
        if "databricks_run_id" not in columns:
            con.execute(
                "ALTER TABLE ingestion_events ADD COLUMN databricks_run_id TEXT"
            )

        if "execution_backend" not in columns:
            con.execute(
                "ALTER TABLE ingestion_events ADD COLUMN execution_backend TEXT"
            )

        if "approval_id" not in columns:
            con.execute(
                "ALTER TABLE ingestion_events ADD COLUMN approval_id TEXT"
            )

        con.commit()


def enqueue_events(records: Iterable[dict]) -> dict:
    initialize()

    accepted = 0
    duplicates = 0
    now = time.time()

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")

        for record in records:
            cursor = con.execute("""
                INSERT OR IGNORE INTO ingestion_events (
                    event_id, source, dataset, event_type,
                    event_timestamp, schema_version,
                    payload_json, status, received_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
            """, (
                record["event_id"],
                record["source"],
                record["dataset"],
                record["event_type"],
                record["event_timestamp"],
                record["schema_version"],
                json.dumps(record["payload"], ensure_ascii=False, default=str),
                now,
                now,
            ))

            if cursor.rowcount == 1:
                accepted += 1
            else:
                duplicates += 1

        con.commit()

    return {
        "accepted": accepted,
        "duplicates": duplicates,
        "total_submitted": accepted + duplicates,
    }


def get_stats():
    initialize()

    with connect() as con:
        total = con.execute(
            "SELECT COUNT(*) FROM ingestion_events"
        ).fetchone()[0]

        rows = con.execute("""
            SELECT status, COUNT(*) AS count
            FROM ingestion_events
            GROUP BY status
        """).fetchall()

        source_rows = con.execute("""
            SELECT
                source,
                COUNT(*) AS total_events,
                SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pending,
                MAX(received_at) AS last_event_at
            FROM ingestion_events
            GROUP BY source
            ORDER BY last_event_at DESC
        """).fetchall()

    return {
        "total_events": total,
        "by_status": {r["status"]: r["count"] for r in rows},
        "sources": [dict(r) for r in source_rows],
    }


def assign_batch(event_rows: Iterable[dict], run_id: str) -> int:
    """Persist the local batch ID before submitting a Databricks job."""
    ids = [int(row["id"]) for row in event_rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")
        cursor = con.execute(
            f"""
            UPDATE ingestion_events
            SET batch_run_id=?, updated_at=?
            WHERE id IN ({placeholders})
              AND status='processing'
              AND (batch_run_id IS NULL OR batch_run_id=?)
            """,
            [run_id, time.time(), *ids, run_id],
        )

        if cursor.rowcount != len(ids):
            raise RuntimeError(
                "Could not assign the batch ID to every claimed event."
            )

    return len(ids)


def set_batch_backend(
    event_rows: Iterable[dict],
    run_id: str,
    backend: str,
) -> int:
    """Persist an immutable backend assignment for a claimed event batch."""
    backend = str(backend).strip().lower()

    if backend not in {"databricks", "duckdb"}:
        raise ValueError(f"Unsupported execution backend: {backend}")

    ids = [int(row["id"]) for row in event_rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")

        records = con.execute(
            f"""
            SELECT id, execution_backend
            FROM ingestion_events
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [*ids, run_id],
        ).fetchall()

        if len(records) != len(ids):
            raise RuntimeError(
                "Backend assignment rejected: batch ownership changed."
            )

        for record in records:
            existing = record["execution_backend"]

            if existing and existing != backend:
                raise RuntimeError(
                    f"Event {record['id']} is already assigned to "
                    f"{existing}; refusing reassignment to {backend}."
                )

        con.execute(
            f"""
            UPDATE ingestion_events
            SET execution_backend=?, updated_at=?
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [backend, time.time(), *ids, run_id],
        )

    return len(ids)


def save_databricks_run(
    event_rows: Iterable[dict],
    run_id: str,
    databricks_run_id: str,
) -> int:
    """Persist the remote Databricks run ID against the claimed events."""
    ids = [int(row["id"]) for row in event_rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)

    with connect() as con:
        cursor = con.execute(
            f"""
            UPDATE ingestion_events
            SET databricks_run_id=?, updated_at=?
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [str(databricks_run_id), time.time(), *ids, run_id],
        )

        if cursor.rowcount != len(ids):
            raise RuntimeError(
                "Could not persist the Databricks run ID for every event."
            )

    return len(ids)


def touch_batch(event_rows: Iterable[dict], run_id: str) -> int:
    """Refresh the processing lease while a Databricks job is running."""
    ids = [int(row["id"]) for row in event_rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)

    with connect() as con:
        cursor = con.execute(
            f"""
            UPDATE ingestion_events
            SET updated_at=?
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [time.time(), *ids, run_id],
        )

    return cursor.rowcount


def get_inflight_batches() -> list[dict]:
    """Return processing batches that have a persistent local run ID."""
    initialize()

    with connect() as con:
        rows = con.execute(
            """
            SELECT *
            FROM ingestion_events
            WHERE status='processing'
              AND batch_run_id IS NOT NULL
            ORDER BY id
            """
        ).fetchall()

    groups = {}

    for row in rows:
        item = dict(row)
        key = (item["dataset"], item["batch_run_id"])
        groups.setdefault(key, []).append(item)

    return [
        {
            "dataset": dataset,
            "batch_run_id": batch_run_id,
            "rows": batch_rows,
        }
        for (dataset, batch_run_id), batch_rows in groups.items()
    ]


def hold_batch_for_approval(event_rows, run_id: str, approval_id: str) -> int:
    """Atomically pause a processing batch until human approval."""
    ids = [int(row["id"]) for row in event_rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")
        cursor = con.execute(
            f"""
            UPDATE ingestion_events
            SET status='pending_approval',
                approval_id=?,
                updated_at=?
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [approval_id, time.time(), *ids, run_id],
        )

        if cursor.rowcount != len(ids):
            raise RuntimeError(
                "Approval hold rejected: batch ownership changed."
            )

    return len(ids)


def resume_approved_batch(approval_id: str) -> int:
    """Resume events associated with an already-approved proposal.

    The caller must verify the proposal is approved in history first.
    """
    approval_id = str(approval_id).strip()
    if not approval_id:
        raise ValueError("approval_id is required")

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")

        cursor = con.execute(
            """
            UPDATE ingestion_events
            SET status='processing',
                updated_at=?,
                error=NULL
            WHERE approval_id=?
              AND status='pending_approval'
              AND batch_run_id IS NOT NULL
            """,
            (time.time(), approval_id),
        )

        if cursor.rowcount == 0:
            raise RuntimeError(
                f"No pending ingestion batch found for approval {approval_id}."
            )

        return cursor.rowcount


def reject_approval_batch(approval_id: str, reason: str) -> int:
    """Mark held events failed after a human rejects their repair proposal."""
    approval_id = str(approval_id).strip()
    if not approval_id:
        raise ValueError("approval_id is required")

    message = str(reason or "Repair proposal rejected by human approval.")[:4000]

    with connect() as con:
        con.execute("BEGIN IMMEDIATE")

        cursor = con.execute(
            """
            UPDATE ingestion_events
            SET status='failed',
                error=?,
                updated_at=?
            WHERE approval_id=?
              AND status='pending_approval'
            """,
            (message, time.time(), approval_id),
        )

        return cursor.rowcount


def get_pending_approval_batches() -> list[dict]:
    """Return batches currently waiting for human approval."""
    initialize()

    with connect() as con:
        rows = con.execute(
            """
            SELECT *
            FROM ingestion_events
            WHERE status='pending_approval'
              AND batch_run_id IS NOT NULL
            ORDER BY id
            """
        ).fetchall()

    groups = {}

    for row in rows:
        item = dict(row)
        key = (
            item["dataset"],
            item["batch_run_id"],
            item["approval_id"],
        )
        groups.setdefault(key, []).append(item)

    return [
        {
            "dataset": dataset,
            "batch_run_id": run_id,
            "approval_id": approval_id,
            "rows": batch_rows,
        }
        for (dataset, run_id, approval_id), batch_rows in groups.items()
    ]
