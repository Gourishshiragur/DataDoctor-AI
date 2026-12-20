import json
import re
import time
import sqlite3
import traceback


from ingestion.event_store import DB_PATH, initialize
from ingestion import event_store
from database import history
from dbx_enterprise import jobs


BATCH_SIZE = 100
POLL_SECONDS = 10
MAX_ATTEMPTS = 3


def claim_batch(limit=BATCH_SIZE):
    initialize()

    con = sqlite3.connect(str(DB_PATH), timeout=30)
    con.row_factory = sqlite3.Row

    try:
        con.execute("BEGIN IMMEDIATE")

        rows = con.execute("""
            SELECT *
            FROM ingestion_events
            WHERE status = 'pending'
              AND dataset = (
                  SELECT dataset FROM ingestion_events
                  WHERE status = 'pending'
                  ORDER BY id LIMIT 1
              )
            ORDER BY id
            LIMIT ?
        """, (limit,)).fetchall()

        if not rows:
            con.commit()
            return []

        ids = [row["id"] for row in rows]
        placeholders = ",".join("?" for _ in ids)

        con.execute(f"""
            UPDATE ingestion_events
            SET status='processing',
                attempts=attempts+1,
                updated_at=?
            WHERE id IN ({placeholders})
        """, [time.time(), *ids])

        claimed = con.execute(f"""
            SELECT *
            FROM ingestion_events
            WHERE id IN ({placeholders})
            ORDER BY id
        """, ids).fetchall()

        con.commit()
        return [dict(row) for row in claimed]

    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def mark_processed(rows, run_id):
    """Atomically acknowledge only events owned by this processing batch."""
    ids = [int(row["id"]) for row in rows]
    if not ids:
        return 0

    placeholders = ",".join("?" for _ in ids)
    now = time.time()

    con = sqlite3.connect(str(DB_PATH), timeout=30)

    try:
        con.execute("BEGIN IMMEDIATE")

        cursor = con.execute(
            f"""
            UPDATE ingestion_events
            SET status='processed',
                processed_at=?,
                updated_at=?,
                error=NULL
            WHERE id IN ({placeholders})
              AND status='processing'
              AND batch_run_id=?
            """,
            [now, now, *ids, run_id],
        )

        if cursor.rowcount != len(ids):
            raise RuntimeError(
                "Processed-event acknowledgement rejected: "
                "batch ownership or processing status changed."
            )

        con.commit()
        return cursor.rowcount

    except Exception:
        con.rollback()
        raise

    finally:
        con.close()


def mark_failed(rows, error, retryable=True, run_id=None):
    """Atomically fail or safely release events belonging to one batch."""
    if not run_id:
        raise ValueError(
            "run_id is required to prevent cross-batch event updates."
        )

    if not rows:
        return 0

    now = time.time()
    con = sqlite3.connect(str(DB_PATH), timeout=30)
    updated = 0

    try:
        con.execute("BEGIN IMMEDIATE")

        for row in rows:
            event_id = int(row["id"])
            attempts = int(row.get("attempts", MAX_ATTEMPTS))

            should_retry = (
                retryable and attempts < MAX_ATTEMPTS
            )

            status = "pending" if should_retry else "failed"

            if should_retry:
                cursor = con.execute(
                    """
                    UPDATE ingestion_events
                    SET status=?,
                        updated_at=?,
                        error=?,
                        batch_run_id=NULL,
                        databricks_run_id=NULL
                    WHERE id=?
                      AND status='processing'
                      AND batch_run_id=?
                    """,
                    (
                        status,
                        now,
                        str(error)[:2000],
                        event_id,
                        run_id,
                    ),
                )
            else:
                cursor = con.execute(
                    """
                    UPDATE ingestion_events
                    SET status=?,
                        updated_at=?,
                        error=?
                    WHERE id=?
                      AND status='processing'
                      AND batch_run_id=?
                    """,
                    (
                        status,
                        now,
                        str(error)[:2000],
                        event_id,
                        run_id,
                    ),
                )

            if cursor.rowcount != 1:
                raise RuntimeError(
                    f"Failure acknowledgement rejected for event {event_id}: "
                    "batch ownership or processing status changed."
                )

            updated += 1

        con.commit()
        return updated

    except Exception:
        con.rollback()
        raise

    finally:
        con.close()


def recover_stale_events():
    now = time.time()

    con = sqlite3.connect(str(DB_PATH), timeout=30)

    try:
        cursor = con.execute("""
            UPDATE ingestion_events
            SET status='pending',
                updated_at=?,
                error='Recovered stale processing claim'
            WHERE status='processing'
              AND batch_run_id IS NULL
              AND updated_at < ?
        """, (now, now - 900))

        con.commit()
        return cursor.rowcount
    finally:
        con.close()



DBX_MODE = "demo"


def _build_jsonl(rows):
    records = []

    for row in rows:
        payload = json.loads(row["payload_json"])

        if not isinstance(payload, dict):
            raise ValueError(f"Invalid payload for event {row['event_id']}")

        records.append({
            "event_id": row["event_id"],
            "source": row["source"],
            "dataset": row["dataset"],
            "event_type": row["event_type"],
            "event_timestamp": row["event_timestamp"],
            "schema_version": row["schema_version"],
            "payload": payload,
        })

    content = "\n".join(
        json.dumps(record, ensure_ascii=False, default=str)
        for record in records
    )

    return (content + "\n").encode("utf-8")


def _fail_batch(run_id, rows, summary, error):
    message = str(error)[:4000]

    history.log_event(
        run_id, "databricks", message, level="error"
    )

    summary["error"] = message
    history.finish_run(run_id, "failed", summary)

    mark_failed(
        rows,
        message,
        retryable=False,
        run_id=run_id,
    )

    print(f"[SPARK FAILED] {run_id}: {message[:300]}")


def process_databricks_dataset(dataset, rows, run_id=None):
    if not rows:
        return False

    is_new = run_id is None

    if is_new:
        run_id = history.new_run(dataset)
        event_store.assign_batch(rows, run_id)
    elif history.get_run(run_id) is None:
        raise RuntimeError(f"Missing history record for {run_id}")

    summary = {
        "engine": "databricks_spark_micro_batch",
        "backend": "databricks",
        "mode": DBX_MODE,
        "dataset": dataset,
        "event_count": len(rows),
        "sources": sorted({r["source"] for r in rows}),
        "input_format": "jsonl",
        "datadoctor_run_id": run_id,
    }

    history.mark_running(run_id, summary)

    remote_ids = {
        str(row["databricks_run_id"])
        for row in rows
        if row.get("databricks_run_id")
    }

    if len(remote_ids) > 1:
        _fail_batch(run_id, rows, summary, "Conflicting Databricks run IDs")
        return False

    databricks_run_id = next(iter(remote_ids), None)

    # Submit only when no Databricks run ID has been persisted.
    # The same idempotency token is reused after an ambiguous timeout.
    if databricks_run_id is None:
        try:
            safe_dataset = re.sub(
                r"[^a-zA-Z0-9_]", "_", dataset
            ).strip("_") or "events"

            jobs.ensure_landing_volume(mode=DBX_MODE)

            source_path = jobs.upload_file_to_volume(
                file_bytes=_build_jsonl(rows),
                dataset_name=f"{safe_dataset}_{run_id}",
                filename_suffix="jsonl",
                mode=DBX_MODE,
            )

            notebook_path = jobs.deploy_notebook(mode=DBX_MODE)

            history.log_event(
                run_id, "databricks",
                "Submitting JSONL batch to Databricks Spark."
            )

            databricks_run_id = jobs.submit_job_run(
                source_path=source_path,
                dataset_name=dataset,
                notebook_path=notebook_path,
                mode=DBX_MODE,
                datadoctor_run_id=run_id,
                input_format="jsonl",
                optimize_after_load=False,
            )

            event_store.save_databricks_run(
                rows, run_id, databricks_run_id
            )

            summary.update({
                "databricks_run_id": str(databricks_run_id),
                "source_path": source_path,
                "notebook_path": notebook_path,
            })

            history.mark_running(run_id, summary)

        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"

            # Keep the batch claimed. Retrying uses the same idempotency key.
            summary["submission_error"] = error[:1500]

            history.log_event(
                run_id,
                "databricks",
                "Submission outcome uncertain; retaining batch for safe retry: "
                + error[:1000],
                level="warning",
            )

            history.mark_running(run_id, summary)
            event_store.touch_batch(rows, run_id)

            print(f"[SUBMISSION UNCERTAIN] {run_id}: {error[:250]}")
            return False

    # Poll the existing remote run.
    try:
        status = jobs.get_run_status(
            str(databricks_run_id), mode=DBX_MODE
        )
    except Exception as exc:
        history.log_event(
            run_id,
            "databricks",
            f"Status lookup failed; will retry: {exc}",
            level="warning",
        )
        event_store.touch_batch(rows, run_id)
        return False

    lifecycle = str(status.get("life_cycle_state") or "").upper()
    result = str(status.get("result_state") or "").upper()

    summary.update({
        "databricks_run_id": str(databricks_run_id),
        "databricks_lifecycle_state": lifecycle,
        "databricks_result_state": result,
        "databricks_run_page_url": status.get("run_page_url", ""),
    })

    terminal = lifecycle in {
        "TERMINATED", "SKIPPED", "INTERNAL_ERROR"
    } or result in {
        "SUCCESS", "FAILED", "TIMEDOUT", "CANCELED"
    }

    if not terminal:
        history.mark_running(run_id, summary)
        event_store.touch_batch(rows, run_id)
        return False

    if result == "SUCCESS":
        history.log_event(
            run_id, "databricks",
            "Databricks Spark job completed successfully."
        )
        history.finish_run(run_id, "success", summary)
        mark_processed(rows, run_id)

        print(
            f"[SPARK SUCCESS] Dataset={dataset} "
            f"Events={len(rows)} LocalRun={run_id} "
            f"DatabricksRun={databricks_run_id}"
        )
        return True

    error = (
        status.get("error_message")
        or status.get("state_message")
        or result
        or lifecycle
        or "Unknown terminal Databricks job state"
    )

    try:
        output = jobs.get_run_output(
            str(databricks_run_id), mode=DBX_MODE
        )
        if output.get("error"):
            error += " | " + str(output["error"])
        if output.get("error_trace"):
            error += " | " + str(output["error_trace"])[:2500]
    except Exception as output_exc:
        error += f" | Output lookup failed: {output_exc}"

    _fail_batch(run_id, rows, summary, error)
    return False



def main():
    initialize()
    recovered = recover_stale_events()

    print("=" * 65)
    print("DATADOCTORAI DATABRICKS SPARK WORKER")
    print("Mode:", DBX_MODE)
    print("Batch size:", BATCH_SIZE)
    print("Poll interval:", POLL_SECONDS, "seconds")
    print("Recovered unassigned events:", recovered)
    print("=" * 65)

    while True:
        try:
            recover_stale_events()

            # Resume existing jobs before claiming new events.
            inflight = event_store.get_inflight_batches()

            if inflight:
                for batch in inflight:
                    process_databricks_dataset(
                        batch["dataset"],
                        batch["rows"],
                        run_id=batch["batch_run_id"],
                    )

                time.sleep(POLL_SECONDS)
                continue

            rows = claim_batch()

            if not rows:
                time.sleep(POLL_SECONDS)
                continue

            process_databricks_dataset(
                rows[0]["dataset"],
                rows,
            )

        except KeyboardInterrupt:
            print("\nDatabricks worker stopped.")
            break

        except Exception:
            traceback.print_exc()
            time.sleep(3)


if __name__ == "__main__":
    main()
