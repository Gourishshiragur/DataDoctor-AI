from ingestion.worker import _prepare_databricks_batch

rows = [{
    "event_id": "diag_001",
    "source": "diagnostic",
    "dataset": "diagnostic",
    "event_type": "INSERT",
    "event_timestamp": "2026-12-19T10:00:00Z",
    "schema_version": 1,
    "payload_json": '{"id": 1, "message": "Databricks preparation test"}'
}]

print(_prepare_databricks_batch("diagnostic", rows, "diagnostic_20261219"))
