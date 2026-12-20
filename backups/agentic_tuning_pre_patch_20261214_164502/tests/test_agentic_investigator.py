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
