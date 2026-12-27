"""Short-term workflow memory and episodic per-mapping history.

Short-term memory lives in ``workflow_run_etl.scope_payload["harness_memory"]``
and records, per mapping, every conversion/critique attempt with a failure
fingerprint. It is bounded and JSON-only, so it needs no schema change.

Episodic memory is read from ``agent_response_etl`` rows of *earlier*
workflows for the same mapping: failed agent calls and critique rejections.
It is summarised and bounded so it can be fed into a re-conversion prompt.
"""
from __future__ import annotations

import copy
import hashlib
import re
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from etl_cc.models import AgentResponseETL

MEMORY_KEY = "harness_memory"
MEMORY_VERSION = 1
SUMMARY_CHARS = 500
FINDING_CHARS = 300
MAX_FINDINGS = 10

# Agents whose past failures help a later conversion of the same mapping.
HISTORY_AGENTS = (
    "CONVERSION_AGENT",
    "CRITIQUE_AGENT",
    "VALIDATION_AGENT",
    "STATIC_VALIDATION_AGENT",
    "SCHEMA_CONTRACT_VALIDATOR",
    "TARGET_EXECUTION_ADAPTER",
    "FUNCTIONAL_PARITY_AGENT",
    "UNIT_TEST_EXECUTION_AGENT",
)
_SUMMARY_KEYS = (
    "failure_reasons",
    "failed_checks",
    "errors",
    "issues",
    "message",
    "summary",
)


def _bounded(value: Any, limit: int) -> str:
    text = " ".join(str(value or "").split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def failure_fingerprint(text: str) -> str:
    """Stable id for 'the same failure': case, digits and spacing ignored."""
    normalised = re.sub(r"\d+", "#", " ".join(str(text or "").lower().split()))
    return hashlib.sha256(normalised.encode("utf-8")).hexdigest()[:16]


def _findings(findings: list[dict[str, Any]] | None) -> list[dict[str, str]]:
    result = []
    for item in (findings or [])[:MAX_FINDINGS]:
        if not isinstance(item, dict):
            continue
        result.append(
            {
                "category": _bounded(item.get("category"), 60),
                "severity": _bounded(item.get("severity"), 20),
                "description": _bounded(item.get("description"), FINDING_CHARS),
            }
        )
    return result


def _findings_text(findings: list[dict[str, str]]) -> str:
    return " | ".join(
        sorted(f"{f['category']}:{f['description']}" for f in findings)
    )


def get_mapping_memory(
    scope_payload: dict[str, Any] | None, etl_object_id: int
) -> dict[str, Any]:
    """Return the memory for one mapping (empty when nothing was recorded)."""
    memory = (scope_payload or {}).get(MEMORY_KEY) or {}
    return (memory.get("mappings") or {}).get(str(etl_object_id)) or {"attempts": []}


def record_attempt(
    scope_payload: dict[str, Any] | None,
    etl_object_id: int,
    *,
    stage: str,
    attempt: int,
    outcome: str,
    error: str | None = None,
    findings: list[dict[str, Any]] | None = None,
    max_entries: int = 20,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Return a NEW scope_payload with one attempt appended.

    A new dict is returned (not mutated in place) so SQLAlchemy sees the JSONB
    column change when the caller assigns it back.
    """
    payload = copy.deepcopy(scope_payload or {})
    memory = payload.setdefault(MEMORY_KEY, {"version": MEMORY_VERSION, "mappings": {}})
    memory.setdefault("version", MEMORY_VERSION)
    mapping_memory = memory.setdefault("mappings", {}).setdefault(
        str(etl_object_id), {"attempts": []}
    )
    bounded_findings = _findings(findings)
    failure_text = error or _findings_text(bounded_findings)
    entry: dict[str, Any] = {
        "stage": stage,
        "attempt": attempt,
        "outcome": outcome,
        "recorded_at": (now or datetime.now(timezone.utc)).isoformat(),
    }
    if failure_text:
        entry["fingerprint"] = failure_fingerprint(failure_text)
    if error:
        entry["summary"] = _bounded(error, SUMMARY_CHARS)
    if bounded_findings:
        entry["findings"] = bounded_findings
    attempts = [*mapping_memory.get("attempts", []), entry]
    mapping_memory["attempts"] = attempts[-max(1, int(max_entries)):]
    return payload


def is_repeating_failure(mapping_memory: dict[str, Any]) -> bool:
    """True when the last two failed attempts share a fingerprint (no progress)."""
    failed = [
        item.get("fingerprint")
        for item in mapping_memory.get("attempts", [])
        if item.get("fingerprint")
    ]
    return len(failed) >= 2 and failed[-1] == failed[-2]


def _summarise_response(record: AgentResponseETL) -> str:
    if record.error_message:
        return _bounded(record.error_message, SUMMARY_CHARS)
    payload = record.response_payload or {}
    for key in _SUMMARY_KEYS:
        value = payload.get(key)
        if not value:
            continue
        if isinstance(value, list):
            parts = [
                item.get("description") or item.get("message") or item
                if isinstance(item, dict)
                else item
                for item in value[:5]
            ]
            return _bounded("; ".join(str(p) for p in parts), SUMMARY_CHARS)
        return _bounded(value, SUMMARY_CHARS)
    return ""


def _is_lesson(record: AgentResponseETL) -> bool:
    if record.status == "FAILED":
        return True
    if record.agent_name == "CRITIQUE_AGENT":
        payload = record.response_payload or {}
        return payload.get("decision") not in (None, "PASS") or bool(
            payload.get("revision_required")
        )
    return False


async def load_mapping_history(
    session: AsyncSession,
    etl_object_id: int,
    *,
    exclude_workflow_run_id: int | None = None,
    max_items: int = 5,
) -> list[dict[str, Any]]:
    """Summaries of past failures for this mapping, newest first."""
    if max_items <= 0:
        return []
    query = (
        select(AgentResponseETL)
        .where(
            AgentResponseETL.etl_object_id == etl_object_id,
            AgentResponseETL.agent_name.in_(HISTORY_AGENTS),
        )
        .order_by(AgentResponseETL.id.desc())
        .limit(max_items * 10)
    )
    if exclude_workflow_run_id is not None:
        query = query.where(
            AgentResponseETL.workflow_run_id != exclude_workflow_run_id
        )
    rows = (await session.scalars(query)).all()
    history: list[dict[str, Any]] = []
    seen: set[str] = set()
    for record in rows:
        if not _is_lesson(record):
            continue
        summary = _summarise_response(record)
        if not summary:
            continue
        fingerprint = failure_fingerprint(f"{record.agent_name}:{summary}")
        if fingerprint in seen:
            continue
        seen.add(fingerprint)
        history.append(
            {
                "workflow_run_id": record.workflow_run_id,
                "agent_name": record.agent_name,
                "status": record.status,
                "attempt": record.attempt_number,
                "lesson": summary,
            }
        )
        if len(history) >= max_items:
            break
    return history
