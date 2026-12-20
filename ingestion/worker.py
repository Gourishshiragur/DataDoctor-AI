import json
import re
import time
import sqlite3
import traceback
import pandas as pd


from ingestion.event_store import DB_PATH, initialize
from ingestion import event_store
from database import history
from dbx_enterprise import jobs
from pipeline import bronze, silver, gold
from storage import router


BATCH_SIZE = 100
POLL_SECONDS = 10
MAX_ATTEMPTS = 3
DBX_MODE = router.current_mode(router.load_settings())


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
                        databricks_run_id=NULL,
                        execution_backend=NULL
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



# Removed duplicate hardcoded DBX_MODE override.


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




def _prepare_databricks_batch(dataset, rows, run_id):
    """Prepare DBFS/Volume input and notebook before committing to Databricks."""
    safe_dataset = re.sub(
        r"[^a-zA-Z0-9_]", "_", str(dataset)
    ).strip("_") or "events"

    jobs.ensure_landing_volume(mode=DBX_MODE)

    source_path = jobs.upload_file_to_volume(
        file_bytes=_build_jsonl(rows),
        dataset_name=f"{safe_dataset}_{run_id}",
        filename_suffix="jsonl",
        mode=DBX_MODE,
    )

    notebook_path = jobs.deploy_notebook(mode=DBX_MODE)

    return {
        "source_path": source_path,
        "notebook_path": notebook_path,
    }


def build_dataframe(rows):
    """Build a Pandas frame matching the Databricks JSONL envelope layout."""
    records = []

    for row in rows:
        payload = json.loads(row["payload_json"])

        if not isinstance(payload, dict):
            raise ValueError(
                f"Invalid payload for event {row['event_id']}: expected an object."
            )

        record = {
            "event_id": row["event_id"],
            "source": row["source"],
            "dataset": row["dataset"],
            "event_type": row["event_type"],
            "event_timestamp": row["event_timestamp"],
            "schema_version": row["schema_version"],
        }

        for key, value in payload.items():
            safe_key = re.sub(r"[^a-zA-Z0-9_]", "_", str(key))
            if isinstance(value, (dict, list)):
                value = json.dumps(
                    value, ensure_ascii=False, default=str
                )
            record[f"payload_{safe_key}"] = value

        records.append(record)

    if not records:
        raise ValueError("Cannot build a DataFrame from an empty batch.")

    frame = pd.DataFrame(records)

    # DuckDB cannot always infer a stable type from mixed string/numeric
    # values in the same object column. Normalize those columns to strings.
    for column in frame.columns:
        values = []
        for value in frame[column].tolist():
            if value is None:
                continue
            try:
                missing = pd.isna(value)
                if isinstance(missing, bool) and missing:
                    continue
            except (TypeError, ValueError):
                pass
            values.append(value)

        has_string = any(isinstance(value, str) for value in values)
        has_numeric = any(
            isinstance(value, (int, float, bool))
            for value in values
        )

        if has_string and has_numeric:
            def normalize(value):
                if value is None:
                    return None
                try:
                    missing = pd.isna(value)
                    if isinstance(missing, bool) and missing:
                        return None
                except (TypeError, ValueError):
                    pass
                return str(value)

            frame[column] = frame[column].map(normalize)

    return frame


def _assert_duckdb_run(run_id):
    selected = router.get_run_backend(run_id)
    if selected != "duckdb":
        raise RuntimeError(
            f"Run {run_id} is not pinned to DuckDB; resolved backend={selected!r}."
        )


def process_duckdb_dataset(
    dataset, rows, run_id=None, selection_reason="DuckDB selected for this batch."
):
    """Run one complete, persistently pinned local Bronze/Silver/Gold batch."""
    if not rows:
        return False

    if run_id is None:
        run_id = history.new_run(dataset)
        event_store.assign_batch(rows, run_id)
    elif history.get_run(run_id) is None:
        raise RuntimeError(f"Missing history record for {run_id}")

    event_store.set_batch_backend(rows, run_id, "duckdb")

    summary = {
        "engine": "local_micro_batch",
        "backend": "duckdb",
        "storage_backend": "duckdb",
        "mode": DBX_MODE,
        "dataset": dataset,
        "event_count": len(rows),
        "sources": sorted({row["source"] for row in rows}),
        "schema_versions": sorted({
            row["schema_version"] for row in rows
        }),
        "backend_selection_reason": str(selection_reason)[:1500],
        "transformation_profile": "shared_pandas_pipeline_modules",
        "parity_note": (
            "Local Pandas Silver/Gold modules are used. The Databricks "
            "notebook uses Spark-native Silver and dataset-specific Gold logic; "
            "the two execution paths are not asserted to be metric-identical."
        ),
    }

    try:
        history.mark_running(run_id, summary)
        history.log_event(
            run_id, "ingestion",
            f"Processing {len(rows)} events using pinned DuckDB storage."
        )

        frame = build_dataframe(rows)
        _assert_duckdb_run(run_id)

        history.log_event(
            run_id, "bronze", "Writing event envelopes to DuckDB Bronze."
        )
        bronze_df = bronze.ingest(frame, dataset, run_id=run_id)
        _assert_duckdb_run(run_id)

        history.log_event(
            run_id, "silver",
            "Running local quality checks and Silver repair transformations."
        )
        approval_ids = {
            str(row.get("approval_id")).strip()
            for row in rows
            if row.get("approval_id")
        }
        if len(approval_ids) > 1:
            raise RuntimeError(
                f"Batch {run_id} contains conflicting repair approvals."
            )
        approved_id = next(iter(approval_ids), None)

        silver_result = silver.process(
            bronze_df,
            dataset,
            run_id,
            explain=True,
            approval_id=approved_id,
        )
        _assert_duckdb_run(run_id)

        if silver_result.get("approval_required"):
            approval_id = silver_result.get("approval_id")
            if not approval_id:
                raise RuntimeError(
                    "Silver requested approval without creating an approval ID."
                )
            held = event_store.hold_batch_for_approval(
                rows, run_id, approval_id
            )
            summary.update({
                "approval_required": True,
                "approval_id": approval_id,
                "pipeline_state": "pending_approval",
                "gold_materialized": False,
                "latest_published": False,
                "held_events": held,
            })
            history.log_event(
                run_id,
                "repair",
                f"Batch paused for human approval ({approval_id}); "
                f"{held} event(s) held. Gold was not published.",
                level="warning",
            )
            history.finish_run(run_id, "pending_approval", summary)
            print(
                f"[APPROVAL REQUIRED] Dataset={dataset} "
                f"Run={run_id} Approval={approval_id}"
            )
            return False

        quality_score = silver_result["quality_score"]
        summary.update({
            "bronze_rows": int(len(bronze_df)),
            "silver_rows": int(len(silver_result["df"])),
            "quality_score": quality_score,
            "below_minimum": bool(silver_result["below_minimum"]),
            "repair_actions": len(silver_result["repair_actions"]),
        })

        if silver_result["below_minimum"]:
            message = (
                "Silver quality gate blocked Gold. "
                f"Quality score: {quality_score}"
            )
            history.log_event(
                run_id, "quality", message, level="warning"
            )
            history.finish_run(run_id, "failed", summary)
            if approved_id:
                history.finish_repair_proposal(
                    approved_id,
                    False,
                    {
                        "run_id": run_id,
                        "reason": message,
                        "quality_score": quality_score,
                    },
                )
            mark_failed(
                rows, message, retryable=False, run_id=run_id
            )
            print(f"[DUCKDB QUALITY BLOCKED] {dataset} | {run_id}")
            return False

        history.log_event(
            run_id, "gold",
            "Building Gold aggregates with the shared local pipeline."
        )
        gold_result = gold.build(
            silver_result["df"], dataset, run_id
        )
        _assert_duckdb_run(run_id)

        summary.update({
            "gold_rows": int(len(gold_result["df"])),
            "kpis": gold_result["kpis"],
        })

        history.finish_run(run_id, "success", summary)
        if approved_id:
            history.finish_repair_proposal(
                approved_id,
                True,
                {
                    "run_id": run_id,
                    "dataset": dataset,
                    "silver_rows": int(len(silver_result["df"])),
                    "gold_rows": int(len(gold_result["df"])),
                    "quality_score": quality_score,
                    "pipeline_state": "success",
                },
            )
        mark_processed(rows, run_id)

        print(
            f"[DUCKDB SUCCESS] Dataset={dataset} "
            f"Events={len(rows)} Run={run_id} Quality={quality_score}"
        )
        return True

    except Exception as exc:
        message = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()

        try:
            history.log_event(
                run_id, "ingestion", message, level="error"
            )
            history.finish_run(
                run_id, "failed", {**summary, "error": message[:4000]}
            )
        finally:
            mark_failed(
                rows, message, retryable=True, run_id=run_id
            )

        print(f"[DUCKDB FAILED] Dataset={dataset} Run={run_id}: {message}")
        return False


def _resolve_inflight_backend(rows, run_id):
    """Resolve an existing batch conservatively; never guess DuckDB for an ambiguous DBX run."""
    assigned = {
        str(row.get("execution_backend") or "").strip().lower()
        for row in rows
        if row.get("execution_backend")
    }

    if len(assigned) > 1:
        raise RuntimeError(
            f"Batch {run_id} has conflicting persisted backend assignments: {assigned}"
        )

    remote_ids = {
        str(row["databricks_run_id"])
        for row in rows
        if row.get("databricks_run_id")
    }

    if assigned:
        backend = next(iter(assigned))
        if backend not in {"databricks", "duckdb"}:
            raise RuntimeError(
                f"Batch {run_id} has an unsupported backend assignment: {backend}"
            )
        if backend == "duckdb" and remote_ids:
            raise RuntimeError(
                f"Batch {run_id} has both a DuckDB assignment and a Databricks run ID."
            )
        return backend

    if remote_ids:
        return "databricks"

    # Compatibility with batches created by the earlier local worker.
    record = history.get_run(run_id)
    if record:
        summary = record.get("summary") or {}
        if isinstance(summary, str):
            summary = json.loads(summary or "{}")
        if isinstance(summary, dict):
            engine = str(summary.get("engine") or "").lower()
            if engine in {"local_micro_batch", "python_micro_batch"}:
                return "duckdb"

    # Legacy Databricks batches may have been submitted before their
    # remote ID was persisted. Resume with the same idempotency key.
    return "databricks"


def process_inflight_batch(batch):
    rows = batch["rows"]
    run_id = batch["batch_run_id"]
    dataset = batch["dataset"]

    backend = _resolve_inflight_backend(rows, run_id)

    # Fills missing assignments on old batches and verifies existing ones.
    event_store.set_batch_backend(rows, run_id, backend)

    if backend == "duckdb":
        return process_duckdb_dataset(
            dataset,
            rows,
            run_id=run_id,
            selection_reason="Resuming the batch's persisted DuckDB assignment.",
        )

    return process_databricks_dataset(
        dataset, rows, run_id=run_id
    )


def process_new_batch(dataset, rows):
    """Choose one backend before any Databricks job can be submitted."""
    if not rows:
        return False

    run_id = history.new_run(dataset)
    event_store.assign_batch(rows, run_id)

    try:
        # Landing-volume check, upload and notebook deployment do not
        # execute the data pipeline. A failure here is safe to fall back.
        prepared = _prepare_databricks_batch(dataset, rows, run_id)

    except Exception as exc:
        reason = (
            "Databricks preparation failed before job submission; "
            f"selected DuckDB. {type(exc).__name__}: {exc}"
        )

        event_store.set_batch_backend(rows, run_id, "duckdb")
        history.log_event(
            run_id, "backend_selection", reason, level="warning"
        )

        return process_duckdb_dataset(
            dataset,
            rows,
            run_id=run_id,
            selection_reason=reason,
        )

    # Persist Databricks before submission. If submission times out or
    # its response is lost, retries must reuse the same idempotency token.
    event_store.set_batch_backend(rows, run_id, "databricks")

    history.log_event(
        run_id, "backend_selection",
        "Databricks preparation succeeded; Databricks selected before job submission."
    )

    return process_databricks_dataset(
        dataset, rows, run_id=run_id, prepared=prepared
    )


def process_databricks_dataset(dataset, rows, run_id=None, prepared=None):
    if not rows:
        return False

    is_new = run_id is None

    if is_new:
        run_id = history.new_run(dataset)
        event_store.assign_batch(rows, run_id)
    elif history.get_run(run_id) is None:
        raise RuntimeError(f"Missing history record for {run_id}")

    # Persist/verify the immutable backend before any remote job submission.
    event_store.set_batch_backend(rows, run_id, "databricks")

    summary = {
        "engine": "databricks_spark_micro_batch",
        "backend": "databricks",
        "storage_backend": "databricks",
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
            if prepared is not None:
                source_path = prepared["source_path"]
                notebook_path = prepared["notebook_path"]
            else:
                # Legacy in-flight Databricks batches repeat preparation
                # with their original run ID and idempotency token.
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
    print("DATADOCTORAI BATCH WORKER")
    print("Databricks mode:", DBX_MODE)
    print("Backend selection: per batch")
    print("Batch size:", BATCH_SIZE)
    print("Poll interval:", POLL_SECONDS, "seconds")
    print("Recovered unassigned events:", recovered)
    print("=" * 65)

    while True:
        try:
            recover_stale_events()

            # Always resume existing batches before claiming new events.
            inflight = event_store.get_inflight_batches()

            if inflight:
                for batch in inflight:
                    process_inflight_batch(batch)

                time.sleep(POLL_SECONDS)
                continue

            rows = claim_batch()

            if not rows:
                time.sleep(POLL_SECONDS)
                continue

            process_new_batch(rows[0]["dataset"], rows)

        except KeyboardInterrupt:
            print("\nWorker stopped.")
            break

        except Exception:
            traceback.print_exc()
            time.sleep(3)


if __name__ == "__main__":
    main()
