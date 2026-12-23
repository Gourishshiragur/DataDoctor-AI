"""Business AI: agentic data investigation plus the existing business tools."""
from __future__ import annotations

import streamlit as st

from ai import business_assistant, sql_generator
from ai.agentic_investigator import investigate
from ai.provider_router import get_active_provider
from config.settings import load_settings
from rag.retriever import retrieve
from storage import router as db



def _render_business_report(result: dict) -> None:
    """Render an executive-facing data reliability intelligence report."""
    trace = result.get("tool_trace", [])
    trace = trace if isinstance(trace, list) else []

    layers = {}
    runs = []
    incidents = []
    quality_results = []
    queue_results = []
    ingestion_events = []

    for item in trace:
        if not isinstance(item, dict) or item.get("status") != "success":
            continue

        tool = item.get("tool", "")
        data = item.get("result", {})
        if not isinstance(data, dict):
            continue

        if tool == "list_available_tables":
            layer = str(data.get("layer", "")).title()
            layers[layer] = data.get("tables", [])

        elif tool == "list_recent_pipeline_runs":
            runs = data.get("runs", []) or []

        elif tool == "list_pipeline_incidents":
            incidents = data.get("incidents", []) or []

        elif tool == "get_dataset_quality_history":
            quality_results.append(data)

        elif tool == "get_ingestion_queue_status":
            queue_results.append(data)

        elif tool == "list_ingestion_events":
            ingestion_events.append(data)

        elif "quality" in tool.lower():
            quality_results.append(data)

    statuses = {}
    for run in runs:
        if isinstance(run, dict):
            status = str(run.get("status", "unknown")).lower()
            statuses[status] = statuses.get(status, 0) + 1

    total = len(runs)
    succeeded = statuses.get("success", 0)
    failed = sum(v for k, v in statuses.items() if k in {"failed", "error"})

    successful_tools = sorted({
        str(item.get("tool"))
        for item in trace
        if isinstance(item, dict)
        and item.get("status") == "success"
        and item.get("tool")
    })
    failed_tools = [
        item for item in trace
        if isinstance(item, dict) and item.get("status") != "success"
    ]

    st.markdown(
        """
        <div style="padding:22px 24px;border-radius:15px;
        background:linear-gradient(120deg,#10243b,#172d43);
        border:1px solid #29445d;margin-bottom:18px;">
          <div style="font-size:12px;letter-spacing:2px;color:#8eb8d9;">
            DATADOCTORAI / INTELLIGENCE CENTER
          </div>
          <div style="font-size:27px;font-weight:700;color:#f1f6fc;margin-top:7px;">
            Data Reliability Overview
          </div>
          <div style="font-size:13px;color:#b5c8d9;margin-top:6px;">
            Evidence-based operational analysis and AI-assisted investigation
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.markdown("### Executive overview")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Executions inspected", total)
    c2.metric("Successful", succeeded)
    c3.metric("Failed", failed)
    c4.metric("Incidents found", len(incidents))

    if total:
        if failed:
            st.warning(
                f"{failed} of {total} returned executions failed or errored."
            )
        else:
            st.success(
                f"All {total} returned executions completed successfully. "
                "This does not independently establish data quality."
            )
    else:
        st.info("Execution health is not yet established by the available evidence.")

    st.markdown("### Data pipeline architecture")

    layer_cols = st.columns(3)
    layer_info = [
        ("Bronze", "Raw data ingestion", "BRONZE"),
        ("Silver", "Cleansing and validation", "SILVER"),
        ("Gold", "Business-ready data", "GOLD"),
    ]

    for col, (layer, description, label) in zip(layer_cols, layer_info):
        with col:
            tables = layers.get(layer)
            if tables is None:
                color, status = "#d69e36", "NOT INSPECTED"
                detail = "No successful layer evidence"
            elif tables:
                color, status = "#20a477", "AVAILABLE"
                detail = ", ".join(str(x) for x in tables)
            else:
                color, status = "#d65b5b", "NOT FOUND"
                detail = "No scoped tables returned"

            st.markdown(
                f"""
                <div style="padding:17px;border-radius:12px;
                border:1px solid #34475b;background:#142438;min-height:130px;">
                  <div style="font-size:11px;letter-spacing:1.5px;color:#8da9c2;">
                    {label}
                  </div>
                  <div style="font-size:21px;font-weight:700;color:#edf4fa;margin:8px 0;">
                    {layer}
                  </div>
                  <div style="font-size:12px;color:{color};font-weight:700;">
                    {status}
                  </div>
                  <div style="font-size:12px;color:#a9bacb;margin-top:7px;">
                    {description}
                  </div>
                  <div style="font-size:12px;color:#d4dfeb;margin-top:5px;">
                    {detail}
                  </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    st.caption(
        "Layer availability is based on successful scoped table lookups. "
        "An unchecked layer is not assumed to be available."
    )

    st.markdown("### AI investigation findings")

    answer = result.get("answer", "")
    if answer:
        with st.container(border=True):
            st.markdown(answer)
    else:
        st.info("No investigation narrative was generated.")

    st.markdown("### Data quality intelligence")

    if quality_results:
        for quality in quality_results:
            if "checks_recorded" not in quality:
                st.json(quality)
                continue

            checks = int(quality.get("checks_recorded") or 0)
            passed = int(quality.get("passed") or 0)
            failed_checks = int(quality.get("failed") or 0)
            score = quality.get("score")

            qc1, qc2, qc3, qc4 = st.columns(4)
            qc1.metric("Checks recorded", checks)
            qc2.metric("Passed", passed)
            qc3.metric("Failed", failed_checks)
            qc4.metric(
                "Pass rate",
                f"{score:.1f}%" if isinstance(score, (int, float)) else "N/A",
            )

            by_layer = quality.get("by_layer", {})
            if by_layer:
                rows = [
                    {"Layer": key.title(), **value}
                    for key, value in by_layer.items()
                ]
                st.dataframe(rows, use_container_width=True, hide_index=True)

            recent = quality.get("recent_checks", [])
            if recent:
                with st.expander("View recorded quality checks"):
                    st.dataframe(
                        recent,
                        use_container_width=True,
                        hide_index=True,
                    )

            if not checks:
                st.info(
                    "No quality checks are recorded for this dataset. "
                    "Quality status is unknown, not passed."
                )
    else:
        st.info("Quality history was not successfully retrieved.")

    st.markdown("### Ingestion intelligence")

    if ingestion_events:
        for event_data in ingestion_events:
            st.write(
                f"Dataset-scoped ingestion events returned: "
                f"**{event_data.get('count', 0)}**"
            )
            if event_data.get("events"):
                st.dataframe(
                    event_data["events"],
                    use_container_width=True,
                    hide_index=True,
                )
            elif event_data.get("count", 0) == 0:
                st.success("No matching ingestion events were returned.")
    else:
        st.caption("Dataset-scoped ingestion event evidence was not retrieved.")

    if queue_results:
        for queue in queue_results:
            st.markdown("**Global ingestion queue (all datasets)**")
            st.caption(
                "These totals are system-wide and must not be interpreted "
                "as belonging to the selected dataset."
            )
            q1, q2, q3 = st.columns(3)
            q1.metric("Total events", queue.get("total_events", 0))
            by_status = queue.get("by_status", {})
            q2.metric("Processed", by_status.get("processed", 0))
            q3.metric("Failed", by_status.get("failed", 0))

    st.markdown("### Operational incidents")

    if incidents:
        st.warning(f"{len(incidents)} incident records returned.")
        with st.expander("Inspect incident records", expanded=True):
            st.dataframe(
                [x for x in incidents if isinstance(x, dict)],
                use_container_width=True,
                hide_index=True,
            )
    elif any(
        isinstance(item, dict)
        and item.get("tool") == "list_pipeline_incidents"
        and item.get("status") == "success"
        for item in trace
    ):
        st.success("No incidents returned by the scoped incident lookup.")
    else:
        st.caption("Incident lookup was not successfully completed.")

    st.markdown("### Investigation coverage")

    cv1, cv2 = st.columns(2)
    cv1.metric("Successful evidence sources", len(successful_tools))
    cv2.metric("Tool failures", len(failed_tools))

    if successful_tools:
        st.caption("Successfully inspected: " + " ? ".join(successful_tools))

    if failed_tools:
        with st.expander("Inspect investigation errors"):
            for item in failed_tools:
                st.error(
                    f"{item.get('tool', 'Unknown tool')}: "
                    f"{item.get('error', 'Execution failed')}"
                )

    if runs:
        with st.expander("Recent execution records"):
            rows = [
                {
                    "Run ID": run.get("run_id"),
                    "Dataset": run.get("dataset"),
                    "Status": str(run.get("status", "unknown")).upper(),
                    "Started": run.get("started_at"),
                    "Finished": run.get("finished_at"),
                }
                for run in runs if isinstance(run, dict)
            ]
            if rows:
                st.dataframe(rows, use_container_width=True, hide_index=True)

    st.caption(
        "All findings are based on returned evidence. Missing evidence is not "
        "interpreted as success. Investigation uses read-only MCP tools."
    )

def _render_agentic_investigator(gold_tables: list[str]) -> None:
    st.subheader("Agentic Data Reliability Investigator")
    st.caption(
        "Investigates pipeline runs, ingestion events, quality history and storage evidence "
        "through bounded read-only MCP tools. It does not modify data."
    )

    from database import history

    available_datasets = {}
    for name in list(gold_tables or []):
        clean = str(name or "").strip()
        if clean:
            available_datasets.setdefault(clean.casefold(), clean)

    try:
        for record in history.get_runs(limit=200) or []:
            clean = str(record.get("dataset") or "").strip()
            if clean:
                available_datasets.setdefault(clean.casefold(), clean)

        for record in history.list_datasets(limit=200) or []:
            clean = str(record.get("name") or "").strip()
            if clean:
                available_datasets.setdefault(clean.casefold(), clean)
    except Exception:
        pass

    dataset_options = ["All datasets"] + sorted(
        available_datasets.values(), key=str.casefold
    )
    selected = st.selectbox(
        "Investigation scope",
        dataset_options,
        key="agentic_dataset_scope",
        help="Optional context for the investigator; use All datasets for a system-wide check.",
    )
    question = st.text_area(
        "What should DataDoctorAI investigate?",
        key="agentic_question",
        height=100,
        placeholder=(
            "Example: Why are ShopSphere payments failing? Inspect recent errors, "
            "the ingestion queue and the related execution history."
        ),
    )

    if st.button("Investigate", key="agentic_investigate_btn", type="primary", use_container_width=True):
        if not question.strip():
            st.warning("Enter a question to investigate.")
            return
        with st.spinner("Planning investigation, executing read-only MCP tools and reviewing evidence..."):
            try:
                result = investigate(
                    question.strip(),
                    selected_dataset=None if selected == "All datasets" else selected,
                )
                st.session_state["ddai_last_investigation"] = result
            except Exception as exc:  # noqa: BLE001 - surface a useful page-level error
                st.error(f"Investigation could not be completed: {exc}")
                return

    result = st.session_state.get("ddai_last_investigation")
    if not result:
        st.info("Ask a question above to start an investigation.")
        return

    st.divider()
    c1, c2, c3 = st.columns(3)
    c1.metric("MCP calls succeeded", result.get("tool_calls_succeeded", 0))
    c2.metric("MCP calls failed", result.get("tool_calls_failed", 0))
    c3.metric("Evidence confidence", str(result.get("confidence", "low")).title())

    mode = result.get("reasoning_mode", "deterministic_rules")
    provider = result.get("provider", "unavailable")
    if mode == "model_assisted":
        synthesis_mode = result.get("synthesis_mode", "model_assisted")
        used = result.get("providers_used", [])
        st.caption(
            f"Planning: model-assisted · Final synthesis: {synthesis_mode.replace('_', ' ')} "
            f"· Providers: **{', '.join(used) or provider}** · Read-only investigation"
        )
        cloud_used = [name for name in used if name != "ollama"]
        if cloud_used:
            st.warning(
                "Cloud AI fallback was used (" + ", ".join(cloud_used) + "). "
                "Investigation prompts and selected evidence were sent to that provider. "
                "Avoid investigating data that must remain exclusively on your local machine."
            )
    else:
        st.warning(
            "Rule-based investigation mode: no live model completed the reasoning step. "
            "Tool observations below are real, but the narrative is deterministic."
        )
        st.caption(f"Provider status: {provider}")

    _render_business_report(result)

    trace = result.get("tool_trace", [])
    with st.expander(f"🔧 Investigation trace ({len(trace)} MCP calls)", expanded=False):
        for index, item in enumerate(trace, 1):
            title = f"{index}. {item.get('tool')} · {item.get('status')} · {item.get('duration_ms', 0)} ms"
            with st.expander(title, expanded=False):
                st.caption(item.get("purpose", ""))
                st.json(item.get("arguments", {}))
                if item.get("status") == "success":
                    st.json(item.get("result", {}))
                else:
                    st.error(item.get("error", "Tool call failed."))

    rag_context = result.get("rag_context", [])
    if rag_context:
        with st.expander(f"📚 Retrieved reference context ({len(rag_context)} matches)", expanded=False):
            st.caption("Keyword-retrieved documentation/history context; this is not live system evidence.")
            for item in rag_context:
                st.markdown(f"**{item.get('source', 'reference')}**")
                st.write(item.get("text", ""))

    st.caption("Safety: read-only MCP tools were used. No repair, replay or data modification was performed.")


def render():
    st.title("🤖 Business AI")
    active_provider = get_active_provider()
    st.caption(
        f"Preferred configured AI provider: **{active_provider}**" +
        (" (offline rule-based fallback for legacy features)" if active_provider == "offline" else "")
    )

    try:
        gold_tables = db.list_tables("gold") or []
    except Exception as exc:  # noqa: BLE001
        gold_tables = []
        st.warning(f"Gold table discovery is currently unavailable: {exc}")

    tab_agent, tab_ask, tab_sql, tab_summary = st.tabs([
        "🕵️ Agentic Investigator",
        "💬 Business Q&A",
        "🧾 SQL Generator",
        "📄 Summary",
    ])

    with tab_agent:
        _render_agentic_investigator(gold_tables)

    if not gold_tables:
        with tab_ask:
            st.info("No Gold datasets yet. Agentic investigation remains available above. Run a pipeline in Pipeline Studio to enable Gold-based Q&A.")
        with tab_sql:
            st.info("Run a pipeline and create a Gold table to enable SQL generation.")
        with tab_summary:
            st.info("Run a pipeline and create a Gold table to enable KPI summaries.")
        return

    def load_gold_dataset(widget_key):
        table_name = st.selectbox(
            "Gold dataset", gold_tables, key=widget_key
        )
        try:
            return table_name, db.read_table("gold", table_name)
        except Exception as exc:  # noqa: BLE001
            st.error(f"Could not read Gold table {table_name}: {exc}")
            return table_name, None

    with tab_ask:
        table_name, gold_df = load_gold_dataset("business_ai_ask_dataset")
        if gold_df is None:
            return
        st.dataframe(gold_df.head(10), use_container_width=True)
        question = st.text_input(
            "Ask a business question about this dataset",
            placeholder="e.g. which category has the highest total revenue?",
        )
        if st.button("Ask", key="ask_btn") and question:
            with st.spinner("Thinking..."):
                kpis = {c: str(gold_df[c].iloc[0]) for c in gold_df.columns[:5]} if len(gold_df) else {}
                answer = business_assistant.ask(question, kpis, gold_df.head(10).to_markdown())
                top_k = load_settings().get("ai", {}).get("rag", {}).get("top_k", 5)
                context = retrieve(question, top_k=top_k)
            st.markdown(answer["answer"])
            st.caption(f"via {answer['provider']}")
            if context:
                with st.expander("📚 Related context (RAG over run history & docs)"):
                    for item in context:
                        st.write(f"**{item['source']}**: {item['text']}")

    with tab_sql:
        table_name, gold_df = load_gold_dataset("business_ai_sql_dataset")
        if gold_df is None:
            return
        nl_query = st.text_input(
            "Describe the query you want",
            placeholder="e.g. top 10 rows by total sales",
        )
        if st.button("Generate SQL", key="sql_btn") and nl_query:
            with st.spinner("Generating SQL..."):
                result = sql_generator.generate_sql(nl_query, gold_df, table_name)
            st.code(result["sql"], language="sql")
            st.caption(f"via {result['provider']}")
            try:
                out = sql_generator.run_query(result["sql"], gold_df, table_name)
                st.dataframe(out, use_container_width=True)
            except Exception as exc:  # noqa: BLE001
                st.error(f"Query failed to execute: {exc}")

    with tab_summary:
        table_name, gold_df = load_gold_dataset("business_ai_summary_dataset")
        if gold_df is None:
            return
        if st.button("Generate business summary", key="summary_btn"):
            with st.spinner("Summarizing..."):
                numeric_cols = gold_df.select_dtypes(include="number").columns[:6]
                kpis = {c: round(float(gold_df[c].sum()), 2) for c in numeric_cols}
                summary = business_assistant.summarize_kpis(kpis)
            st.markdown(summary["summary"])
            st.caption(f"via {summary['provider']}")
