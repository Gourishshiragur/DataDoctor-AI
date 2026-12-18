"""Silver layer with human-approved repair gating."""
from __future__ import annotations

import pandas as pd

from ai.repair_engine import preview_repair, apply_approved_repair
from config.settings import get_quality_settings, load_settings
from database import history
from pipeline import lineage, quality
from storage import router as db


def process(
    bronze_df: pd.DataFrame,
    dataset_name: str,
    run_id: str,
    explain: bool = True,
    approval_id: str | None = None,
) -> dict:
    working_df = bronze_df.drop(
        columns=["_ingested_at", "_row_hash"],
        errors="ignore",
    ).copy()

    quality_settings = get_quality_settings(load_settings())
    pre_checks = quality.run_all_checks(working_df, quality_settings)

    for check in pre_checks:
        history.log_quality_check(
            run_id,
            check["check_name"],
            "bronze",
            check["passed"],
            check["details"],
        )

    if approval_id:
        approval = history.get_repair_proposal(approval_id)

        if not approval:
            raise ValueError(f"Repair approval {approval_id} was not found.")

        if approval["status"] != "approved":
            raise ValueError(
                f"Repair approval {approval_id} is not approved."
            )

        if approval["run_id"] != run_id or approval["dataset"] != dataset_name:
            raise ValueError("Repair approval does not match this pipeline run.")

        approved_actions = approval["proposal"].get("actions", [])
        repaired_df, applied_actions = apply_approved_repair(
            working_df,
            approved_actions,
            explain=explain,
        )

        post_checks = quality.run_all_checks(repaired_df, quality_settings)
        score = quality.quality_score(post_checks)
        below_minimum = score < quality_settings.get("minimum_score", 70)

        for check in post_checks:
            history.log_quality_check(
                run_id,
                check["check_name"],
                "silver",
                check["passed"],
                check["details"],
            )

        if not below_minimum:
            db.write_table("silver", dataset_name, repaired_df, run_id=run_id)
            lineage.record(
                run_id,
                "bronze",
                dataset_name,
                "silver",
                dataset_name,
                f"Human-approved repair {approval_id} applied",
            )

        return {
            "df": repaired_df,
            "candidate_df": repaired_df.copy(),
            "pre_checks": pre_checks,
            "post_checks": post_checks,
            "repair_actions": applied_actions,
            "quality_score": score,
            "below_minimum": below_minimum,
            "approval_required": False,
            "approval_id": approval_id,
            "approval_status": "approved",
            "repair_preview": {
                "proposed_actions": len(applied_actions),
                "source_modified": False,
            },
        }

    candidate_df, actions, preview_summary = preview_repair(working_df)
    score_before = quality.quality_score(pre_checks)

    if actions:
        proposal = {
            "actions": actions,
            "summary": preview_summary,
            "quality_before": score_before,
            "source_layer": "bronze",
            "source_rows": len(working_df),
        }

        approval_id = history.create_repair_proposal(
            run_id,
            dataset_name,
            proposal,
        )

        history.log_event(
            run_id,
            "repair",
            f"Repair proposal {approval_id} created. "
            f"{len(actions)} action(s) require human approval. "
            "No data was modified.",
            level="warning",
        )

        return {
            "df": working_df,
            "candidate_df": candidate_df,
            "pre_checks": pre_checks,
            "post_checks": pre_checks,
            "repair_actions": actions,
            "quality_score": score_before,
            "below_minimum": True,
            "approval_required": True,
            "approval_id": approval_id,
            "approval_status": "pending",
            "repair_preview": preview_summary,
        }

    post_checks = quality.run_all_checks(working_df, quality_settings)
    score = quality.quality_score(post_checks)
    below_minimum = score < quality_settings.get("minimum_score", 70)

    for check in post_checks:
        history.log_quality_check(
            run_id,
            check["check_name"],
            "silver",
            check["passed"],
            check["details"],
        )

    if not below_minimum:
        db.write_table("silver", dataset_name, working_df, run_id=run_id)
        lineage.record(
            run_id,
            "bronze",
            dataset_name,
            "silver",
            dataset_name,
            "Quality-checked data; no repair required",
        )

    return {
        "df": working_df,
        "candidate_df": working_df.copy(),
        "pre_checks": pre_checks,
        "post_checks": post_checks,
        "repair_actions": [],
        "quality_score": score,
        "below_minimum": below_minimum,
        "approval_required": False,
        "approval_id": None,
        "approval_status": None,
        "repair_preview": {
            "proposed_actions": 0,
            "total_rows_affected": 0,
            "source_modified": False,
        },
    }
