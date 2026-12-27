"""Feedback loop: send validation failures back to conversion.

When validation fails for mappings in a migration, ``plan_repair`` decides
(deterministically) whether another conversion attempt is worthwhile:

- repair is enabled (``HARNESS_MAX_REPAIR_ITERATIONS`` > 0);
- every failed mapping still has iterations left;
- no failed mapping failed the same way as last time (no progress).

If so, ``queue_repair_conversion`` creates a new CONVERSION child of the
migration for the failed mappings only. Its ``scope_payload.repair_feedback``
carries structured validation findings that the Conversion Agent receives as
critique feedback. The orchestrator picks it up like any queued conversion,
and the normal conversion -> validation graph runs again.

Repair state is kept on the migration: ``scope_payload["harness_repair"]``.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from etl_cc.harness.memory import failure_fingerprint
from etl_cc.models import ETLObjectETL, WorkflowEventETL, WorkflowRunETL

REPAIR_KEY = "harness_repair"
REPAIR_QUEUED_STAGE = "REPAIR_QUEUED"


@dataclass
class RepairPlan:
    eligible: bool
    reason: str
    parent_scope: dict[str, Any]
    iterations: dict[str, int] = field(default_factory=dict)


def validation_feedback(result: Any) -> list[dict[str, Any]]:
    """Structured, bounded feedback for the Conversion Agent from one result."""
    def value(name: str) -> Any:
        return getattr(result, name, None) if not isinstance(result, dict) else result.get(name)

    details = {
        key: value(key)
        for key in (
            "match_percentage",
            "rows_compared",
            "confidence_index",
            "target_execution",
            "schema_validation",
            "oracle_strength",
        )
        if value(key) is not None
    }
    return [
        {
            "category": "VALIDATION_FAILURE",
            "severity": "CRITICAL",
            "description": str(value("failure_reason") or "Validation failed.")[:2000],
            "recommendation": str(
                value("recommendation")
                or "Fix the generated transform so validation passes; keep valid behaviour."
            )[:2000],
            "validation_details": {k: str(v)[:200] for k, v in details.items()},
        }
    ]


def plan_repair(
    parent_scope: dict[str, Any] | None,
    failures: dict[int, str],
    max_iterations: int,
) -> RepairPlan:
    """Decide whether to repair. ``failures`` maps etl_object_id -> reason."""
    scope = copy.deepcopy(parent_scope or {})
    if max_iterations <= 0:
        return RepairPlan(False, "Repair loop is disabled.", scope)
    if not failures:
        return RepairPlan(False, "No failed mappings.", scope)
    state = scope.setdefault(REPAIR_KEY, {})
    iterations: dict[str, int] = {}
    for etl_object_id, reason in failures.items():
        entry = state.setdefault(str(etl_object_id), {"iterations": 0, "fingerprints": []})
        fingerprint = failure_fingerprint(reason)
        previous = entry["fingerprints"][-1] if entry["fingerprints"] else None
        entry["fingerprints"] = [*entry["fingerprints"], fingerprint][-10:]
        if entry["iterations"] >= max_iterations:
            return RepairPlan(
                False,
                f"Repair iterations used up for mapping {etl_object_id} "
                f"({entry['iterations']}/{max_iterations}).",
                scope,
            )
        if previous == fingerprint:
            return RepairPlan(
                False,
                f"No progress: mapping {etl_object_id} failed the same way twice.",
                scope,
            )
        iterations[str(etl_object_id)] = entry["iterations"] + 1
    for key, count in iterations.items():
        state[key]["iterations"] = count
    return RepairPlan(True, "Repair queued.", scope, iterations)


async def queue_repair_conversion(
    session: AsyncSession,
    *,
    parent: WorkflowRunETL,
    validation: WorkflowRunETL,
    feedback: dict[int, list[dict[str, Any]]],
    trigger: str,
    iterations: dict[str, int] | None = None,
) -> WorkflowRunETL:
    """Queue a CONVERSION child that re-converts the failed mappings."""
    previous_conversion = None
    conversion_id = (validation.scope_payload or {}).get("conversion_workflow_id")
    if conversion_id:
        previous_conversion = await session.scalar(
            select(WorkflowRunETL).where(WorkflowRunETL.workflow_id == conversion_id)
        )
    previous_scope = (previous_conversion.scope_payload if previous_conversion else {}) or {}
    ids = sorted(feedback)
    conversion = WorkflowRunETL(
        workflow_id=f"CONV-{uuid4()}",
        batch_id=parent.workflow_id,
        repository_id=validation.repository_id,
        current_stage="CONVERSION",
        overall_status="QUEUED",
        job_type="CONVERSION",
        job_status="QUEUED",
        scope_payload={
            "etl_object_ids": ids,
            "target_platform": previous_scope.get("target_platform", "DATABRICKS"),
            "target_framework": previous_scope.get("target_framework", "PYSPARK"),
            "follow_migration_waves": previous_scope.get("follow_migration_waves", True),
            "repair_feedback": {str(k): v for k, v in feedback.items()},
            "repair_of_validation_workflow_id": validation.workflow_id,
            "repair_trigger": trigger,
            "repair_iterations": iterations or {},
        },
        max_attempts=1,
    )
    session.add(conversion)
    await session.flush()
    for mapping in (
        await session.scalars(select(ETLObjectETL).where(ETLObjectETL.id.in_(ids)))
    ).all():
        mapping.migration_status = "QUEUED"
    parent.current_stage = REPAIR_QUEUED_STAGE
    parent.job_status = "RUNNING"
    parent.overall_status = "RUNNING"
    parent.failure_stage = None
    parent.failure_reason = None
    parent.completed_at = None
    for run_id, event_type, message in (
        (conversion.id, "REPAIR_CONVERSION_QUEUED", "Repair conversion queued from validation findings."),
        (parent.id, "MIGRATION_REPAIR_QUEUED", "Validation failed; a repair conversion was queued."),
    ):
        session.add(
            WorkflowEventETL(
                workflow_run_id=run_id,
                event_type=event_type,
                stage_name="CONVERSION" if run_id == conversion.id else "MIGRATION",
                status="QUEUED",
                progress_percentage=0 if run_id == conversion.id else 70,
                message=message,
                event_payload={
                    "conversion_workflow_id": conversion.workflow_id,
                    "validation_workflow_id": validation.workflow_id,
                    "etl_object_ids": ids,
                    "trigger": trigger,
                    "iterations": iterations or {},
                },
                actor_type="SYSTEM",
            )
        )
    return conversion
