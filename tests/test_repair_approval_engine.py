import pandas as pd
import pytest

from ai.repair_engine import (
    preview_repair,
    apply_approved_repair,
)


def test_preview_does_not_modify_source():
    df = pd.DataFrame({"quantity": [1, -5, 3, 4]})
    original = df.copy(deep=True)

    candidate, actions, summary = preview_repair(df)

    pd.testing.assert_frame_equal(df, original)
    assert actions
    assert summary["source_modified"] is False
    assert not candidate.equals(df)


def test_preview_classifies_risks():
    df = pd.DataFrame({"quantity": [1, -5, 3, 4]})

    _, actions, summary = preview_repair(df)

    assert any(action["risk"] == "high" for action in actions)
    assert summary["proposed_actions"] == len(actions)


def test_approved_actions_can_be_applied():
    df = pd.DataFrame({"quantity": [1, -5, 3, 4]})
    _, actions, _ = preview_repair(df)

    repaired, executed = apply_approved_repair(df, actions)

    assert (repaired["quantity"] >= 0).all()
    assert executed


def test_unapproved_actions_are_rejected():
    df = pd.DataFrame({"quantity": [1, -5, 3, 4]})

    with pytest.raises(ValueError):
        apply_approved_repair(df, [])


def test_modified_data_invalidates_old_approval():
    df = pd.DataFrame({"quantity": [1, -5, 3, 4]})
    _, actions, _ = preview_repair(df)

    changed_df = pd.DataFrame({"quantity": [1, -10, 3, 4]})

    with pytest.raises(ValueError, match="no longer matches"):
        apply_approved_repair(changed_df, actions)
