import pytest
from database import history


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(history, "DB_PATH", tmp_path / "history.db")


def test_proposal_starts_pending(isolated_db):
    approval_id = history.create_repair_proposal(
        "run-001", "orders", {"actions": [{"issue": "null_values"}]}
    )

    proposal = history.get_repair_proposal(approval_id)
    assert proposal["status"] == "pending"
    assert proposal["run_id"] == "run-001"
    assert proposal["proposal"]["actions"][0]["issue"] == "null_values"


def test_approved_proposal_can_be_executed(isolated_db):
    approval_id = history.create_repair_proposal("run-002", "orders", {})

    assert history.decide_repair_proposal(
        approval_id, "approved", "admin", "Reviewed proposal"
    )

    assert history.claim_repair_execution(approval_id, actor="admin")

    assert history.finish_repair_proposal(
        approval_id, True, {"rows_changed": 10}
    )

    proposal = history.get_repair_proposal(approval_id)
    assert proposal["status"] == "executed"
    assert proposal["execution_summary"]["rows_changed"] == 10


def test_rejected_proposal_cannot_be_executed(isolated_db):
    approval_id = history.create_repair_proposal("run-003", "orders", {})

    assert history.decide_repair_proposal(
        approval_id, "rejected", "admin", "Unsafe changes"
    )

    assert not history.finish_repair_proposal(approval_id, True, {})

    proposal = history.get_repair_proposal(approval_id)
    assert proposal["status"] == "rejected"


def test_pending_proposal_cannot_be_executed(isolated_db):
    approval_id = history.create_repair_proposal("run-004", "orders", {})

    assert not history.finish_repair_proposal(approval_id, True, {})
    assert history.get_repair_proposal(approval_id)["status"] == "pending"


def test_proposal_decision_can_only_be_made_once(isolated_db):
    approval_id = history.create_repair_proposal("run-005", "orders", {})

    assert history.decide_repair_proposal(
        approval_id, "approved", "admin"
    )
    assert not history.decide_repair_proposal(
        approval_id, "rejected", "admin"
    )


def test_invalid_decision_is_rejected(isolated_db):
    approval_id = history.create_repair_proposal("run-006", "orders", {})

    with pytest.raises(ValueError):
        history.decide_repair_proposal(
            approval_id, "maybe", "admin"
        )


def test_list_pending_proposals(isolated_db):
    history.create_repair_proposal("run-007", "orders", {})
    history.create_repair_proposal("run-008", "customers", {})

    proposals = history.list_repair_proposals(status="pending")
    assert len(proposals) == 2
