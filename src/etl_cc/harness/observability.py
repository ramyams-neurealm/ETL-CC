"""Observability and monitoring: heartbeats, stuck-job reaper, metrics, alerts
and a per-migration trace.

Trace id: the migration's ``workflow_id`` (``MIG-…``) is the trace id. Every
child workflow already carries it in ``batch_id``, so events, agent calls,
reviews and gate decisions of one migration can be joined without a new
column. ``build_trace`` returns that joined timeline.
"""
from __future__ import annotations

import logging
import os
import socket
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from etl_cc.config import settings
from etl_cc.models import (
    AgentResponseETL,
    ETLObjectETL,
    HumanReviewETL,
    WorkerHeartbeatETL,
    WorkflowEventETL,
    WorkflowRunETL,
)

logger = logging.getLogger("etl_cc.harness.observability")

STAGE_JOB_TYPES = ("DISCOVERY", "CONVERSION", "VALIDATION", "DEPLOYMENT")
_started_at = datetime.now(timezone.utc)
_last_heartbeat: dict[str, float] = {}


def worker_id(process_name: str) -> str:
    return f"{process_name}:{socket.gethostname()}:{os.getpid()}"


async def write_heartbeat(
    process_name: str,
    *,
    details: dict[str, Any] | None = None,
    session_factory=None,
    now_monotonic: float | None = None,
) -> bool:
    """Upsert this process's heartbeat, at most once per interval. Never raises."""
    interval = int(settings.harness_heartbeat_interval_seconds)
    if interval <= 0:
        return False
    now_mono = time.monotonic() if now_monotonic is None else now_monotonic
    last = _last_heartbeat.get(process_name)
    if last is not None and now_mono - last < interval:
        return False
    _last_heartbeat[process_name] = now_mono
    if session_factory is None:
        from etl_cc.database import SessionFactory as session_factory  # noqa: N813
    try:
        async with session_factory() as session:
            key = worker_id(process_name)
            now = datetime.now(timezone.utc)
            row = await session.get(WorkerHeartbeatETL, key)
            if row is None:
                row = WorkerHeartbeatETL(
                    worker_id=key,
                    process_name=process_name,
                    host_name=socket.gethostname(),
                    process_id=os.getpid(),
                    started_at=_started_at,
                    last_seen_at=now,
                    details=details or {},
                )
                session.add(row)
            else:
                row.last_seen_at = now
                row.details = details or {}
            await session.commit()
        return True
    except Exception as exc:  # noqa: BLE001 - monitoring must not stop work
        logger.warning("HARNESS_HEARTBEAT_FAILED %s: %s", process_name, exc)
        return False


async def reap_stuck_jobs(
    session: AsyncSession, stuck_seconds: int, now: datetime | None = None
) -> list[str]:
    """Fail stage jobs that have been RUNNING with no update for too long.

    A crashed worker leaves its job RUNNING forever; this marks it FAILED with
    triage fields (never COMPLETED) and fails its running parent migration.
    """
    if stuck_seconds <= 0:
        return []
    current = now or datetime.now(timezone.utc)
    cutoff = current - timedelta(seconds=stuck_seconds)
    rows = (
        await session.scalars(
            select(WorkflowRunETL).where(
                WorkflowRunETL.job_status == "RUNNING",
                WorkflowRunETL.job_type.in_(STAGE_JOB_TYPES),
                WorkflowRunETL.updated_at < cutoff,
            )
        )
    ).all()
    reaped = []
    for row in rows:
        reason = (
            f"Reaped by harness: RUNNING with no update for over {stuck_seconds} s "
            "(worker probably stopped)."
        )
        row.job_status = "FAILED"
        row.overall_status = "FAILED"
        row.failure_stage = "HARNESS_REAPER"
        row.failure_reason = reason
        row.completed_at = current
        session.add(
            WorkflowEventETL(
                workflow_run_id=row.id,
                event_type="HARNESS_STUCK_JOB_FAILED",
                stage_name=row.job_type,
                status="FAILED",
                progress_percentage=None,
                message=reason,
                event_payload={"last_update": row.updated_at.isoformat() if row.updated_at else None},
                actor_type="SYSTEM",
            )
        )
        if row.batch_id:
            parent = await session.scalar(
                select(WorkflowRunETL).where(
                    WorkflowRunETL.workflow_id == row.batch_id,
                    WorkflowRunETL.job_type == "MIGRATION",
                    WorkflowRunETL.job_status.in_(["RUNNING", "QUEUED"]),
                )
            )
            if parent is not None:
                parent.job_status = "FAILED"
                parent.overall_status = "FAILED"
                parent.failure_stage = "HARNESS_REAPER"
                parent.failure_reason = f"{row.workflow_id}: {reason}"
                parent.completed_at = current
        reaped.append(row.workflow_id)
        logger.warning("HARNESS_STUCK_JOB_FAILED %s", row.workflow_id)
    await session.commit()
    return reaped


def _age_seconds(value: datetime | None, now: datetime) -> float | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return round((now - value).total_seconds(), 1)


async def health(session: AsyncSession, now: datetime | None = None) -> dict[str, Any]:
    current = now or datetime.now(timezone.utc)
    stale_after = int(settings.harness_heartbeat_stale_seconds)
    workers = []
    for row in (await session.scalars(select(WorkerHeartbeatETL))).all():
        age = _age_seconds(row.last_seen_at, current)
        workers.append(
            {
                "worker_id": row.worker_id,
                "process_name": row.process_name,
                "host_name": row.host_name,
                "process_id": row.process_id,
                "last_seen_at": row.last_seen_at,
                "seconds_since_last_seen": age,
                "stale": age is None or age > stale_after,
                "details": row.details or {},
            }
        )
    live = {w["process_name"] for w in workers if not w["stale"]}
    expected = {"LANGGRAPH_ORCHESTRATOR", "DISCOVERY_WORKER"}
    return {
        "status": "ok" if expected <= live else "degraded",
        "missing_processes": sorted(expected - live),
        "stale_after_seconds": stale_after,
        "workers": sorted(workers, key=lambda w: w["worker_id"]),
    }


async def metrics(session: AsyncSession, now: datetime | None = None) -> dict[str, Any]:
    """Operational metrics computed from the database, plus active alerts."""
    current = now or datetime.now(timezone.utc)
    day_ago = current - timedelta(days=1)

    queue = [
        {"job_type": job_type, "job_status": status, "count": count}
        for job_type, status, count in (
            await session.execute(
                select(WorkflowRunETL.job_type, WorkflowRunETL.job_status, func.count())
                .group_by(WorkflowRunETL.job_type, WorkflowRunETL.job_status)
            )
        ).all()
    ]
    oldest_queued = {
        job_type: _age_seconds(created, current)
        for job_type, created in (
            await session.execute(
                select(WorkflowRunETL.job_type, func.min(WorkflowRunETL.created_at))
                .where(WorkflowRunETL.job_status == "QUEUED")
                .group_by(WorkflowRunETL.job_type)
            )
        ).all()
    }
    mapping_status = {
        status: count
        for status, count in (
            await session.execute(
                select(ETLObjectETL.migration_status, func.count())
                .group_by(ETLObjectETL.migration_status)
            )
        ).all()
    }
    llm = [
        {
            "agent_name": agent,
            "calls": calls,
            "failed_calls": int(failed or 0),
            "input_tokens": int(tokens_in or 0),
            "output_tokens": int(tokens_out or 0),
        }
        for agent, calls, failed, tokens_in, tokens_out in (
            await session.execute(
                select(
                    AgentResponseETL.agent_name,
                    func.count(),
                    func.count().filter(AgentResponseETL.status == "FAILED"),
                    func.sum(AgentResponseETL.input_tokens),
                    func.sum(AgentResponseETL.output_tokens),
                )
                .where(AgentResponseETL.created_at >= day_ago)
                .group_by(AgentResponseETL.agent_name)
            )
        ).all()
    ]
    harness_events = {
        event_type: count
        for event_type, count in (
            await session.execute(
                select(WorkflowEventETL.event_type, func.count())
                .where(
                    WorkflowEventETL.created_at >= day_ago,
                    WorkflowEventETL.event_type.in_(
                        [
                            "REPAIR_CONVERSION_QUEUED",
                            "HARNESS_REPEATED_FAILURE",
                            "HUMAN_REVIEW_REQUESTED",
                            "HUMAN_REVIEW_DECIDED",
                            "HARNESS_STUCK_JOB_FAILED",
                        ]
                    ),
                )
                .group_by(WorkflowEventETL.event_type)
            )
        ).all()
    }
    pending = (
        await session.scalars(
            select(HumanReviewETL).where(HumanReviewETL.status == "PENDING")
        )
    ).all()
    sla = int(settings.hitl_review_sla_seconds)
    pending_ages = [_age_seconds(r.created_at, current) or 0 for r in pending]

    stuck_after = int(settings.harness_stuck_job_seconds)
    long_running = []
    if stuck_after > 0:
        long_running = (
            await session.scalars(
                select(WorkflowRunETL.workflow_id).where(
                    WorkflowRunETL.job_status == "RUNNING",
                    WorkflowRunETL.job_type.in_(STAGE_JOB_TYPES),
                    WorkflowRunETL.updated_at < current - timedelta(seconds=stuck_after),
                )
            )
        ).all()
    health_view = await health(session, current)

    alerts = []
    if long_running:
        alerts.append({"code": "STUCK_JOBS", "severity": "critical", "workflow_ids": list(long_running)})
    if health_view["missing_processes"]:
        alerts.append({"code": "WORKER_HEARTBEAT_MISSING", "severity": "critical",
                       "processes": health_view["missing_processes"]})
    breached = [r.id for r, age in zip(pending, pending_ages) if sla > 0 and age > sla]
    if breached:
        alerts.append({"code": "REVIEW_SLA_BREACHED", "severity": "warning", "review_ids": breached})

    return {
        "generated_at": current,
        "queue": queue,
        "oldest_queued_age_seconds": oldest_queued,
        "mapping_status_counts": mapping_status,
        "llm_last_24h": llm,
        "harness_events_last_24h": harness_events,
        "human_review": {
            "pending": len(pending),
            "oldest_pending_age_seconds": max(pending_ages) if pending_ages else None,
            "sla_seconds": sla,
            "sla_breached": len(breached),
        },
        "alerts": alerts,
    }


def _manifest_summary(manifest: dict[str, Any] | None) -> dict[str, Any] | None:
    if not manifest:
        return None
    return {
        "total_tokens": manifest.get("total_tokens"),
        "budget_tokens": manifest.get("budget_tokens"),
        "over_budget": manifest.get("over_budget"),
        "changed_sections": [
            {"name": s.get("name"), "status": s.get("status"), "reasons": s.get("reasons")}
            for s in manifest.get("sections", [])
            if s.get("status") != "INCLUDED"
        ],
    }


async def build_trace(session: AsyncSession, workflow_id: str) -> dict[str, Any] | None:
    """Everything that happened in one migration, in time order."""
    start = await session.scalar(
        select(WorkflowRunETL).where(WorkflowRunETL.workflow_id == workflow_id)
    )
    if start is None:
        return None
    trace_id = start.workflow_id if start.job_type == "MIGRATION" or not start.batch_id else start.batch_id
    workflows = (
        await session.scalars(
            select(WorkflowRunETL)
            .where(
                (WorkflowRunETL.workflow_id == trace_id)
                | (WorkflowRunETL.batch_id == trace_id)
            )
            .order_by(WorkflowRunETL.id)
        )
    ).all()
    ids = [w.id for w in workflows]
    by_id = {w.id: w.workflow_id for w in workflows}
    events = (
        await session.scalars(
            select(WorkflowEventETL)
            .where(WorkflowEventETL.workflow_run_id.in_(ids))
            .order_by(WorkflowEventETL.id)
        )
    ).all()
    calls = (
        await session.scalars(
            select(AgentResponseETL)
            .where(AgentResponseETL.workflow_run_id.in_(ids))
            .order_by(AgentResponseETL.id)
        )
    ).all()
    reviews = (
        await session.scalars(
            select(HumanReviewETL)
            .where(HumanReviewETL.workflow_run_id.in_(ids))
            .order_by(HumanReviewETL.id)
        )
    ).all()
    timeline: list[dict[str, Any]] = []
    for event in events:
        timeline.append({
            "at": event.created_at, "kind": "EVENT", "workflow_id": by_id.get(event.workflow_run_id),
            "type": event.event_type, "status": event.status, "message": event.message,
            "payload": event.event_payload,
        })
    for call in calls:
        timeline.append({
            "at": call.started_at or call.created_at, "kind": "AGENT_CALL",
            "workflow_id": by_id.get(call.workflow_run_id), "type": call.agent_name,
            "status": call.status, "etl_object_id": call.etl_object_id,
            "attempt": call.attempt_number, "agent_version": call.agent_version,
            "prompt_version": call.prompt_version, "model_name": call.model_name,
            "input_tokens": call.input_tokens, "output_tokens": call.output_tokens,
            "error": (call.error_message or "")[:1000] or None,
            "context": _manifest_summary(getattr(call, "context_manifest", None)),
        })
    for review in reviews:
        timeline.append({
            "at": review.created_at, "kind": "HUMAN_REVIEW",
            "workflow_id": by_id.get(review.workflow_run_id), "type": review.stage,
            "status": review.status, "reason_code": review.reason_code,
            "review_id": review.id, "reviewer": review.reviewer,
            "decided_at": review.decided_at,
        })
    epoch = datetime.min.replace(tzinfo=timezone.utc)

    def sort_key(item):
        at = item["at"]
        if at is not None and at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        return at or epoch

    timeline.sort(key=sort_key)
    return {
        "trace_id": trace_id,
        "workflows": [
            {
                "workflow_id": w.workflow_id, "job_type": w.job_type,
                "job_status": w.job_status, "current_stage": w.current_stage,
                "failure_stage": w.failure_stage, "failure_reason": w.failure_reason,
                "created_at": w.created_at, "completed_at": w.completed_at,
            }
            for w in workflows
        ],
        "totals": {
            "agent_calls": len(calls),
            "failed_agent_calls": sum(1 for c in calls if c.status == "FAILED"),
            "input_tokens": sum(c.input_tokens or 0 for c in calls),
            "output_tokens": sum(c.output_tokens or 0 for c in calls),
            "human_reviews": len(reviews),
        },
        "timeline": timeline,
    }
