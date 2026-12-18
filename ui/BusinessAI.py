"""Business AI: agentic data investigation plus the existing business tools."""
from __future__ import annotations

import streamlit as st

from ai import business_assistant, sql_generator
from ai.agentic_investigator import investigate
from ai.provider_router import get_active_provider
from config.settings import load_settings
from rag.retriever import retrieve
from storage import router as db


def _render_agentic_investigator(gold_tables: list[str]) -> None:
    st.subheader("Agentic Data Reliability Investigator")
    st.caption(
        "Investigates pipeline runs, ingestion events, quality history and storage evidence "
        "through bounded read-only MCP tools. It does not modify data."
    )

    dataset_options = ["All datasets"] + list(gold_tables)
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

    st.markdown(result.get("answer", "No answer was returned."))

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

    table_name = st.selectbox("Gold dataset", gold_tables, key="business_ai_gold_dataset")
    try:
        gold_df = db.read_table("gold", table_name)
    except Exception as exc:  # noqa: BLE001
        st.error(f"Could not read Gold table {table_name}: {exc}")
        return

    with tab_ask:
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
        if st.button("Generate business summary", key="summary_btn"):
            with st.spinner("Summarizing..."):
                numeric_cols = gold_df.select_dtypes(include="number").columns[:6]
                kpis = {c: round(float(gold_df[c].sum()), 2) for c in numeric_cols}
                summary = business_assistant.summarize_kpis(kpis)
            st.markdown(summary["summary"])
            st.caption(f"via {summary['provider']}")
