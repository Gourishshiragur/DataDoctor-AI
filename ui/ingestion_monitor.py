
import re
from datetime import datetime

import streamlit as st

from ingestion import event_store


def _format_time(value):
    if value is None:
        return "?"
    try:
        return datetime.fromtimestamp(float(value)).strftime(
            "%d %b %Y %H:%M:%S"
        )
    except (TypeError, ValueError, OSError):
        return "?"


def _safe_error(value):
    text = str(value or "")[:300]

    text = re.sub(
        r"(?i)bearer\s+[A-Za-z0-9._~+/=-]+",
        "Bearer [REDACTED]",
        text,
    )
    text = re.sub(
        r"(?i)(token|password|secret)\s*[=:]\s*[^\s,;]+",
        r"\1=[REDACTED]",
        text,
    )

    return text


@st.fragment(run_every="5s")
def render_ingestion_monitor(detailed=False):
    """Render live metrics directly from the durable ingestion event store."""

    st.markdown("### Live Ingestion Operations")

    try:
        stats = event_store.get_stats()

        counts = stats.get("by_status", {})
        sources = stats.get("sources", [])

        total = int(stats.get("total_events", 0))
        pending = int(counts.get("pending", 0))
        processing = int(counts.get("processing", 0))
        processed = int(counts.get("processed", 0))
        failed = int(counts.get("failed", 0))

        columns = st.columns(5)

        metrics = [
            ("Total Events", total),
            ("Queued", pending),
            ("Processing", processing),
            ("Processed", processed),
            ("Failed", failed),
        ]

        for column, (label, value) in zip(columns, metrics):
            column.metric(label, f"{value:,}")

        if total:
            st.caption(
                f"{len(sources)} source(s) connected through the local "
                "ingestion gateway. Refreshing every 5 seconds."
            )
        else:
            st.info(
                "No events have been received yet. Connect a source or "
                "upload a dataset through Pipeline Studio."
            )

        if not detailed:
            return

        st.divider()
        st.markdown("#### Source Activity")

        if sources:
            source_rows = []

            for item in sources:
                source_rows.append({
                    "Source": item.get("source"),
                    "Total Events": item.get("total_events", 0),
                    "Pending": item.get("pending", 0),
                    "Last Event": _format_time(
                        item.get("last_event_at")
                    ),
                })

            st.dataframe(
                source_rows,
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.caption("No ingestion sources recorded.")

        st.divider()
        st.markdown("#### Recent Ingestion Events")

        with event_store.connect() as con:
            rows = con.execute("""
                SELECT
                    event_id,
                    source,
                    dataset,
                    event_type,
                    status,
                    attempts,
                    received_at,
                    error
                FROM ingestion_events
                ORDER BY id DESC
                LIMIT 20
            """).fetchall()

            failed_rows = con.execute("""
                SELECT
                    event_id,
                    source,
                    dataset,
                    event_type,
                    attempts,
                    updated_at,
                    error
                FROM ingestion_events
                WHERE status='failed'
                ORDER BY updated_at DESC
                LIMIT 10
            """).fetchall()

        recent = []

        for row in rows:
            item = dict(row)
            recent.append({
                "Event ID": str(item["event_id"])[:18],
                "Source": item["source"],
                "Dataset": item["dataset"],
                "Event Type": item["event_type"],
                "Status": item["status"],
                "Attempts": item["attempts"],
                "Received": _format_time(item["received_at"]),
            })

        if recent:
            st.dataframe(
                recent,
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.caption("No events available.")

        st.divider()
        st.markdown("#### Failed Event Diagnostics")

        if failed_rows:
            failed = []

            for row in failed_rows:
                item = dict(row)
                failed.append({
                    "Event ID": str(item["event_id"])[:18],
                    "Source": item["source"],
                    "Dataset": item["dataset"],
                    "Event Type": item["event_type"],
                    "Attempts": item["attempts"],
                    "Last Updated": _format_time(item["updated_at"]),
                    "Error": _safe_error(item["error"]),
                })

            st.dataframe(
                failed,
                use_container_width=True,
                hide_index=True,
            )
        else:
            st.success("No failed ingestion events.")

    except Exception as exc:
        st.warning(
            "Ingestion monitoring is temporarily unavailable: "
            f"{type(exc).__name__}: {str(exc)[:300]}"
        )
