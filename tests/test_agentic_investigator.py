from ai import agentic_investigator as agent


def test_extract_json_object_with_fence_and_leading_text():
    value = agent._extract_json_object(
        "Here is the plan:\n```json\n{\"steps\": []}\n```"
    )
    assert value == {"steps": []}


def test_validate_step_rejects_unlisted_and_invalid_tools():
    assert agent._validate_step({"tool": "delete_table", "arguments": {}}) is None
    assert agent._validate_step({
        "tool": "get_execution_details",
        "arguments": {"run_id": "bad id; DROP TABLE"},
    }) is None


def test_validate_step_normalizes_and_bounds_limits():
    step = agent._validate_step({
        "tool": "list_recent_pipeline_runs",
        "arguments": {"limit": 1000},
        "purpose": "Recent runs",
    })
    assert step["arguments"]["limit"] == 100


def test_deterministic_planner_uses_read_only_tools_for_ingestion_and_loss():
    steps = agent._deterministic_steps(
        "Investigate ingestion events and data loss in Bronze, Silver and Gold",
        selected_dataset="orders",
    )
    names = [item["tool"] for item in steps]
    assert "get_ingestion_queue_status" in names
    assert "list_ingestion_events" in names
    assert "list_available_tables" in names
    assert all(name in agent.TOOL_CATALOG for name in names)


def test_investigate_executes_real_tool_executor_and_labels_rule_based_mode(monkeypatch):
    monkeypatch.setattr(agent, "_model_json", lambda *_args: (None, None, "No model configured"))
    monkeypatch.setattr(agent, "_model_text", lambda *_args: (None, None, "No model configured"))
    monkeypatch.setattr(agent, "_collect_rag", lambda *_args: [])

    calls = []

    def fake_executor(name, arguments):
        calls.append((name, arguments))
        if name == "list_recent_pipeline_runs":
            return {"count": 1, "runs": [{"run_id": "abc12345", "dataset": "orders", "status": "failed"}]}
        if name == "list_pipeline_incidents":
            return {"count": 1, "incidents": [{"run_id": "abc12345", "dataset": "orders", "status": "failed"}]}
        return {"ok": True}

    result = agent.investigate(
        "Why did the orders pipeline fail?",
        tool_executor=fake_executor,
    )

    assert result["reasoning_mode"] == "deterministic_rules"
    assert result["read_only"] is True
    assert result["changed_data"] is False
    assert result["tool_calls_succeeded"] >= 2
    assert any(name == "list_pipeline_incidents" for name, _ in calls)
    assert "rule-based synthesis" in result["answer"]


def test_tool_validation_never_accepts_sql_or_write_actions():
    for name in ("run_sql", "execute_sql", "repair_data", "replay_events", "delete_event"):
        assert name not in agent.TOOL_CATALOG


def test_model_generated_tool_arguments_are_rejected_when_malformed():
    assert agent._validate_step({
        "tool": "list_recent_pipeline_runs",
        "arguments": {"limit": "not-a-number"},
    }) is None
    assert agent._validate_step({
        "tool": "list_ingestion_events",
        "arguments": {"status": "executing", "limit": 5},
    }) is None


def test_semantic_dedup_ignores_different_limits_for_incident_lists():
    first = agent._validate_step({
        "tool": "list_pipeline_incidents", "arguments": {"limit": 15}
    })
    second = agent._validate_step({
        "tool": "list_pipeline_incidents", "arguments": {"limit": 50}
    })
    assert first is not None and second is not None
    assert agent._tool_key(first) == agent._tool_key(second)


def test_semantic_dedup_keeps_ingestion_filters_distinct():
    failed = agent._validate_step({
        "tool": "list_ingestion_events",
        "arguments": {"status": "failed", "limit": 10},
    })
    pending = agent._validate_step({
        "tool": "list_ingestion_events",
        "arguments": {"status": "pending", "limit": 10},
    })
    assert failed is not None and pending is not None
    assert agent._tool_key(failed) != agent._tool_key(pending)


def test_collect_rag_preserves_retrieval_score_and_kind(monkeypatch):
    monkeypatch.setattr(
        agent, "retrieve",
        lambda *_args, **_kwargs: [{
            "source": "architecture.md",
            "kind": "documentation",
            "score": 0.875,
            "text": "Relevant architecture reference text.",
        }],
    )
    result = agent._collect_rag("architecture", 5)
    assert result[0]["score"] == 0.875
    assert result[0]["kind"] == "documentation"


def test_model_plan_with_unavailable_synthesis_is_labeled_explicitly(monkeypatch):
    monkeypatch.setattr(
        agent, "_model_json",
        lambda *_args: ({"steps": [{"tool": "get_ingestion_queue_status", "arguments": {}}]}, "ollama", None),
    )
    monkeypatch.setattr(
        agent, "_model_text",
        lambda *_args: (None, None, "synthetic synthesis timeout"),
    )
    monkeypatch.setattr(agent, "_collect_rag", lambda *_args: [])

    result = agent.investigate(
        "Check ingestion queue",
        tool_executor=lambda *_args: {"total_events": 0, "by_status": {}},
    )

    assert result["planning_mode"] == "model_assisted"
    assert result["synthesis_mode"] == "deterministic_rules"
    assert result["reasoning_mode"] == "model_plan_rule_based_synthesis"
    assert result["model_error"] == "synthetic synthesis timeout"


def test_incident_and_ingestion_question_gets_required_evidence_coverage():
    steps = agent._deterministic_steps(
        "Investigate ShopSphere ingestion queue and recent pipeline incidents",
        selected_dataset=None,
    )
    by_tool = {step["tool"]: step for step in steps}
    assert "list_recent_pipeline_runs" in by_tool
    assert "list_pipeline_incidents" in by_tool
    assert "get_ingestion_queue_status" in by_tool
    assert by_tool["list_ingestion_events"]["arguments"]["status"] == "failed"



def test_evidence_compaction_keeps_failed_event_details_and_queue_status():
    trace = [
        {
            "tool": "list_recent_pipeline_runs",
            "status": "success",
            "result": {"count": 100, "runs": [
                {"run_id": "abc12345", "dataset": "orders", "status": "failed", "summary": {"engine": "local", "error": "old route"}}
            ]},
        },
        {
            "tool": "get_ingestion_queue_status",
            "status": "success",
            "result": {"total_events": 8, "by_status": {"failed": 2, "processed": 6}},
        },
        {
            "tool": "list_ingestion_events",
            "status": "success",
            "result": {"count": 1, "events": [{
                "event_id": "evt-1", "dataset": "payments", "status": "failed",
                "attempts": 3, "error": "Expected DuckDB, but router reports databricks."
            }]},
        },
    ]
    evidence = agent._evidence_text(trace, [], max_chars=4200)
    assert "total_events" in evidence
    assert "evt-1" in evidence
    assert "Expected DuckDB" in evidence


def test_local_model_followup_is_opt_in(monkeypatch):
    monkeypatch.setattr(agent, "load_settings", lambda: {"ai": {"agentic": {
        "max_tool_calls": 5, "max_plan_steps": 4,
        "max_followup_steps": 1, "enable_model_followup": False,
    }, "rag": {"top_k": 3}}})
    monkeypatch.setattr(agent, "_collect_rag", lambda *_args: [])
    monkeypatch.setattr(agent, "_model_json", lambda *_args: ({"steps": []}, "ollama", None))
    monkeypatch.setattr(agent, "_model_text", lambda *_args: ("Findings: none", "ollama", None))
    monkeypatch.setattr(agent, "_execute_steps", lambda *args, **kwargs: [])
    result = agent.investigate("Check current pipeline status", tool_executor=lambda *_: {})
    assert result["synthesis_mode"] == "model_assisted"

def test_investigator_reconciles_model_claims_with_live_mcp_evidence(monkeypatch):
    monkeypatch.setattr(
        agent, "_model_json",
        lambda *_args: ({"steps": []}, "ollama", None),
    )
    monkeypatch.setattr(
        agent, "_model_text",
        lambda *_args: (
            "No recent successful pipeline runs for Ecommerce. "
            "There are 2 failed Ecommerce ingestion events.",
            "ollama",
            None,
        ),
    )
    monkeypatch.setattr(agent, "_collect_rag", lambda *_args: [])

    def fake_executor(name, arguments):
        if name == "list_recent_pipeline_runs":
            return {
                "count": 3,
                "runs": [
                    {"run_id": "a1234567", "dataset": "ecommerce", "status": "success"},
                    {"run_id": "b1234567", "dataset": "ecommerce", "status": "success"},
                    {"run_id": "c1234567", "dataset": "ecommerce", "status": "success"},
                ],
            }
        if name == "list_ingestion_events":
            return {"count": 0, "events": []}
        if name == "get_ingestion_queue_status":
            return {
                "total_events": 13,
                "by_status": {"processed": 11, "failed": 2},
            }
        return {"count": 0, "incidents": []}

    result = agent.investigate(
        "Investigate Ecommerce pipeline runs and ingestion events",
        selected_dataset="ecommerce",
        tool_executor=fake_executor,
    )

    answer = result["answer"]
    assert "No recent successful pipeline runs" not in answer
    assert "2 failed Ecommerce ingestion events" not in answer
    assert "Recent executions returned: 3" in answer
    assert "Successful executions: 3" in answer
    assert "Dataset-scoped ingestion events returned: 0" in answer
    assert "Global ingestion queue (all datasets)" in answer
    assert "2 failed" in answer
