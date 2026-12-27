"""Human in the loop: pause a workflow for a review, then resume it.

Pause and resume follow the database-as-queue design. A paused workflow gets
``job_status='PAUSED'`` and ``current_stage='AWAITING_HUMAN_REVIEW'``, so the
orchestrator never claims it. A decision either re-queues work (status
``QUEUED``), which the orchestrator then claims like any other job, or fails
the workflow. No LangGraph checkpoint is needed, and a restart loses nothing.

Review stages and the decisions they accept:

- ``CONVERSION`` (critique never approved the code):
  APPROVED -> the mapping's latest artifacts are accepted as converted and the
  conversion resumes (other mappings continue, then validation runs);
  CHANGES_REQUESTED -> the mapping is converted again with the comment as
  feedback; REJECTED -> the conversion and migration fail.
- ``VALIDATION`` (validation failed and could not be repaired automatically):
  CHANGES_REQUESTED -> a repair conversion is queued with the comment as
  feedback; REJECTED -> the migration fails. APPROVED is not accepted:
  a person cannot override the deterministic validation gate.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from etl_cc.harness.repair import queue_repair_conversion
from etl_cc.models import (
    ETLObjectETL,
    GeneratedArtifactETL,
    HumanReviewETL,
    WorkflowEventETL,
    WorkflowRunETL,
)

AWAITING_STAGE = "AWAITING_HUMAN_REVIEW"
PAUSED = "PAUSED"
ALLOWED_DECISIONS = {
    "CONVERSION": ["APPROVED", "CHANGES_REQUESTED", "REJECTED"],
    "VALIDATION": ["CHANGES_REQUESTED", "REJECTED"],
}


class ReviewDecisionError(ValueError):
    """The decision is not allowed for this review."""


def _event(run_id: int, event_type: str, status: str, message: str, payload: dict) -> WorkflowEventETL:
    return WorkflowEventETL(
        workflow_run_id=run_id,
        event_type=event_type,
        stage_name="HUMAN_REVIEW",
        status=status,
        progress_percentage=None,
        message=message,
        event_payload=payload,
        actor_type="SYSTEM",
    )


def _pause(row: WorkflowRunETL, review_id: int) -> None:
    row.job_status = PAUSED
    row.overall_status = PAUSED
    row.current_stage = AWAITING_STAGE
    row.approval_status = "PENDING"
    row.approval_details = {**(row.approval_details or {}), "human_review_id": review_id}
    row.completed_at = None


async def _parent(session: AsyncSession, workflow: WorkflowRunETL) -> WorkflowRunETL | None:
    if not workflow.batch_id:
        return None
    return await session.scalar(
        select(WorkflowRunETL).where(
            WorkflowRunETL.workflow_id == workflow.batch_id,
            WorkflowRunETL.job_type == "MIGRATION",
        )
    )


async def open_review(
    session: AsyncSession,
    *,
    workflow: WorkflowRunETL,
    stage: str,
    reason_code: str,
    payload: dict[str, Any],
    etl_object_id: int | None = None,
) -> HumanReviewETL:
    """Create a PENDING review and pause the workflow and its migration."""
    if stage not in ALLOWED_DECISIONS:
        raise ValueError(f"Unknown review stage {stage}.")
    review = HumanReviewETL(
        workflow_run_id=workflow.id,
        migration_workflow_id=workflow.batch_id,
        etl_object_id=etl_object_id,
        stage=stage,
        reason_code=reason_code,
        payload=payload,
        status="PENDING",
    )
    session.add(review)
    await session.flush()
    _pause(workflow, review.id)
    parent = await _parent(session, workflow)
    if parent is not None:
        _pause(parent, review.id)
        session.add(
            _event(
                parent.id, "MIGRATION_AWAITING_HUMAN_REVIEW", PAUSED,
                f"Migration paused for human review ({stage}: {reason_code}).",
                {"human_review_id": review.id, "workflow_id": workflow.workflow_id},
            )
        )
    session.add(
        _event(
            workflow.id, "HUMAN_REVIEW_REQUESTED", PAUSED,
            f"Human review requested: {reason_code}.",
            {"human_review_id": review.id, "etl_object_id": etl_object_id, "stage": stage},
        )
    )
    return review


def _requeue(row: WorkflowRunETL) -> None:
    row.job_status = "QUEUED"
    row.overall_status = "QUEUED"
    row.current_stage = "CONVERSION"
    row.approval_status = "APPROVED"
    row.failure_stage = None
    row.failure_reason = None
    row.completed_at = None


def _resume_parent(parent: WorkflowRunETL | None, stage: str) -> None:
    if parent is None:
        return
    parent.job_status = "RUNNING"
    parent.overall_status = "RUNNING"
    parent.current_stage = stage
    parent.approval_status = "APPROVED"


def _fail(row: WorkflowRunETL | None, stage: str, reason: str) -> None:
    if row is None:
        return
    row.job_status = "FAILED"
    row.overall_status = "FAILED"
    row.current_stage = f"{stage}_FAILED"
    row.failure_stage = stage
    row.failure_reason = reason[:4000]
    row.approval_status = "REJECTED"
    row.completed_at = datetime.now(timezone.utc)


def _human_feedback(comment: str | None) -> list[dict[str, Any]]:
    return [
        {
            "category": "HUMAN_REVIEW",
            "severity": "CRITICAL",
            "description": (comment or "A reviewer requested changes.")[:4000],
            "recommendation": "Apply the reviewer's request without changing valid behaviour.",
        }
    ]


async def decide(
    session: AsyncSession,
    review_id: int,
    *,
    decision: str,
    reviewer: str | None,
    comment: str | None,
) -> HumanReviewETL:
    """Record a decision and apply its effect. Caller commits."""
    review = await session.get(HumanReviewETL, review_id)
    if review is None:
        raise ReviewDecisionError("Review not found.")
    if review.status != "PENDING":
        raise ReviewDecisionError(f"Review is already {review.status}.")
    if decision not in ALLOWED_DECISIONS[review.stage]:
        raise ReviewDecisionError(
            f"{decision} is not allowed for a {review.stage} review. "
            f"Allowed: {', '.join(ALLOWED_DECISIONS[review.stage])}."
        )
    if decision == "CHANGES_REQUESTED" and not (comment or "").strip():
        raise ReviewDecisionError("A comment is required when requesting changes.")

    workflow = await session.get(WorkflowRunETL, review.workflow_run_id)
    if workflow is None:
        raise ReviewDecisionError("The reviewed workflow no longer exists.")
    parent = await _parent(session, workflow)
    review.status = decision
    review.reviewer = reviewer
    review.comment = comment
    review.decided_at = datetime.now(timezone.utc)
    workflow.approval_details = {
        **(workflow.approval_details or {}),
        "decision": decision,
        "reviewer": reviewer,
        "decided_at": review.decided_at.isoformat(),
    }

    if review.stage == "CONVERSION":
        await _decide_conversion(session, review, workflow, parent, decision, comment)
    else:
        await _decide_validation(session, review, workflow, parent, decision, comment)

    session.add(
        _event(
            workflow.id, "HUMAN_REVIEW_DECIDED", decision,
            f"Review {review.id} decided: {decision}.",
            {"human_review_id": review.id, "reviewer": reviewer, "comment": (comment or "")[:1000]},
        )
    )
    return review


async def _decide_conversion(session, review, workflow, parent, decision, comment) -> None:
    mapping = (
        await session.get(ETLObjectETL, review.etl_object_id)
        if review.etl_object_id
        else None
    )
    scope = dict(workflow.scope_payload or {})
    if decision == "REJECTED":
        reason = f"Rejected by reviewer: {comment or 'no comment'}"
        if mapping is not None:
            mapping.migration_status = "CONVERSION_FAILED"
        for other in (
            await session.scalars(
                select(ETLObjectETL).where(
                    ETLObjectETL.id.in_(scope.get("etl_object_ids", [])),
                    ETLObjectETL.migration_status.in_(["QUEUED", "CONVERTING"]),
                )
            )
        ).all():
            other.migration_status = "CONVERSION_FAILED"
        _fail(workflow, "CONVERSION", reason)
        _fail(parent, "CONVERSION", reason)
        return

    if mapping is not None and decision == "APPROVED":
        mapping.migration_status = "CONVERTED"
        for artifact in (
            await session.scalars(
                select(GeneratedArtifactETL).where(
                    GeneratedArtifactETL.workflow_run_id == workflow.id,
                    GeneratedArtifactETL.etl_object_id == mapping.id,
                    GeneratedArtifactETL.validation_status == "CRITIQUE_FAILED",
                )
            )
        ).all():
            artifact.validation_status = "HUMAN_APPROVED"
    elif mapping is not None:  # CHANGES_REQUESTED
        mapping.migration_status = "QUEUED"
        feedback = dict(scope.get("reviewer_feedback") or {})
        feedback[str(mapping.id)] = _human_feedback(comment)
        scope["reviewer_feedback"] = feedback
    scope["resumed"] = True
    workflow.scope_payload = scope
    _requeue(workflow)
    _resume_parent(parent, "CONVERSION")


async def _decide_validation(session, review, workflow, parent, decision, comment) -> None:
    failed_ids = [int(i) for i in (review.payload or {}).get("etl_object_ids", [])]
    mappings = (
        await session.scalars(select(ETLObjectETL).where(ETLObjectETL.id.in_(failed_ids)))
    ).all() if failed_ids else []
    if decision == "REJECTED":
        reason = f"Rejected by reviewer: {comment or 'no comment'}"
        for mapping in mappings:
            mapping.migration_status = "VALIDATION_FAILED"
        workflow.approval_status = "REJECTED"
        workflow.current_stage = "VALIDATION_COMPLETED"
        workflow.job_status = "FAILED"
        workflow.overall_status = "FAILED"
        _fail(parent, "VALIDATION", reason)
        return
    # CHANGES_REQUESTED: re-convert the failed mappings with the comment.
    workflow.approval_status = "APPROVED"
    workflow.current_stage = "VALIDATION_COMPLETED"
    workflow.job_status = "FAILED"
    workflow.overall_status = "FAILED"
    if parent is None:
        raise ReviewDecisionError("This validation does not belong to a migration.")
    previous = (review.payload or {}).get("feedback") or {}
    feedback = {
        mapping.id: [*previous.get(str(mapping.id), []), *_human_feedback(comment)]
        for mapping in mappings
    }
    await queue_repair_conversion(
        session,
        parent=parent,
        validation=workflow,
        feedback=feedback,
        trigger="HUMAN_REVIEW",
    )


def to_response_dict(review: HumanReviewETL) -> dict[str, Any]:
    return {
        "id": review.id,
        "workflow_run_id": review.workflow_run_id,
        "migration_workflow_id": review.migration_workflow_id,
        "etl_object_id": review.etl_object_id,
        "stage": review.stage,
        "reason_code": review.reason_code,
        "status": review.status,
        "payload": review.payload or {},
        "reviewer": review.reviewer,
        "comment": review.comment,
        "decided_at": review.decided_at,
        "created_at": review.created_at,
        "allowed_decisions": (
            ALLOWED_DECISIONS.get(review.stage, []) if review.status == "PENDING" else []
        ),
    }
