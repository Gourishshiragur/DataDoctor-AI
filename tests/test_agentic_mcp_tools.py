"""Isolated MCP-handler integration tests without launching an MCP transport server."""
import asyncio
import json
import sys
import types
from pathlib import Path


def _install_fake_mcp(monkeypatch):
    class TextBlock:
        def __init__(self, text):
            self.text = text

    class ToolResult:
        def __init__(self, value):
            self.content = [TextBlock(json.dumps(value, ensure_ascii=False))]
            self.isError = False

    class FakeMCPServer:
        def __init__(self, *_args, **_kwargs):
            self.registry = {}

        def tool(self):
            def decorate(function):
                self.registry[function.__name__] = function
                return function
            return decorate

        async def call_tool(self, name, arguments, context=None):
            return ToolResult(self.registry[name](**arguments))

    mcp_package = types.ModuleType("mcp")
    mcp_server_package = types.ModuleType("mcp.server")
    mcp_server_package.MCPServer = FakeMCPServer
    mcp_package.server = mcp_server_package
    monkeypatch.setitem(sys.modules, "mcp", mcp_package)
    monkeypatch.setitem(sys.modules, "mcp.server", mcp_server_package)

    dbx_package = types.ModuleType("dbx_enterprise")
    dbx_package.__path__ = []
    dbx_jobs = types.ModuleType("dbx_enterprise.jobs")
    monkeypatch.setitem(sys.modules, "dbx_enterprise", dbx_package)
    monkeypatch.setitem(sys.modules, "dbx_enterprise.jobs", dbx_jobs)


def test_read_only_mcp_tools_return_queue_event_and_execution_evidence(monkeypatch, tmp_path):
    _install_fake_mcp(monkeypatch)

    from database import history
    from ingestion import event_store
    from ai.agentic_investigator import execute_mcp_tool

    old_history_path = history.DB_PATH
    old_event_path = event_store.DB_PATH
    try:
        history.DB_PATH = tmp_path / "history.sqlite3"
        event_store.DB_PATH = tmp_path / "events.sqlite3"

        run_id = history.new_run("orders")
        history.mark_running(run_id, {
            "engine": "local_micro_batch",
            "backend": "duckdb",
            "storage_backend": "duckdb",
        })
        history.log_event(run_id, "silver", "A quality check was evaluated.")
        history.log_quality_check(run_id, "null_thresholds", "silver", True, {"offenders": []})
        history.log_repair(run_id, "amount", "null values", "median imputation", 1, "rule")
        history.log_lineage(run_id, "bronze", "orders", "silver", "orders", "repair")
        history.finish_run(run_id, "success", {"backend": "duckdb"})

        event_store.enqueue_events([{
            "event_id": "agent-test-event",
            "source": "agent-test",
            "dataset": "orders",
            "event_type": "UPSERT",
            "event_timestamp": "2026-12-14T10:00:00Z",
            "schema_version": "1",
            "payload": {"order_id": "O-1", "customer_email": "private@example.com"},
        }])

        queue = execute_mcp_tool("get_ingestion_queue_status", {})
        assert queue["total_events"] == 1
        assert queue["by_status"]["pending"] == 1

        event_list = execute_mcp_tool(
            "list_ingestion_events", {"status": "pending", "limit": 10}
        )
        encoded = json.dumps(event_list)
        assert "agent-test-event" in encoded
        assert "private@example.com" not in encoded

        details = execute_mcp_tool(
            "get_execution_details", {"run_id": run_id}
        )
        assert details["execution"]["run_id"] == run_id
        assert len(details["quality_checks"]) == 1
        assert len(details["repairs"]) == 1
        assert len(details["lineage"]) == 1

    finally:
        history.DB_PATH = old_history_path
        event_store.DB_PATH = old_event_path
