"""Harness: deterministic controls, human in the loop, feedback loop and
observability (offline)."""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

import pytest

from etl_cc import conversion_service, langgraph_orchestrator as orch
from etl_cc.agents.deployment_agent import GitDeploymentAgent, GitDeploymentContext
from etl_cc.harness import observability, policy, review, state_machine
from etl_cc.harness.repair import REPAIR_KEY, plan_repair, validation_feedback
from etl_cc.models import (
    ETLObjectETL,
    GeneratedArtifactETL,
    HumanReviewETL,
    WorkerHeartbeatETL,
    WorkflowEventETL,
    WorkflowRunETL,
)


# ----------------------------------------------------- deterministic gates


def test_conversion_readiness_lists_every_reason():
    ok = policy.conversion_readiness(
        discovery_status="ANALYZED", has_dependency_cycle=False, migration_wave=1
    )
    assert ok.passed and ok.reasons == []
    bad = policy.conversion_readiness(
        discovery_status="DISCOVERED", has_dependency_cycle=True, migration_wave=None,
        gliner_enforced=True, gliner_decision="HUMAN_REVIEW",
    )
    assert not bad.passed and len(bad.reasons) == 4
    assert bad.as_dict()["policy_version"] == policy.POLICY_VERSION


def _pass_inputs(**overrides):
    values = dict(
        static_status="PASSED", unit_status="PASSED", synthetic_status="PASSED",
        reference_status="PASSED", oracle_strength="STRONG",
        full_reference_coverage=True, human_review_required=False,
        target_status="PASSED", match_percentage=96.0,
        minimum_functional_parity=0.95, confidence=0.8, confidence_threshold=0.6,
    )
    values.update(overrides)
    return values


def test_validation_pass_gate_matches_previous_rule():
    assert policy.validation_pass(**_pass_inputs()).passed
    assert policy.validation_pass(**_pass_inputs(match_percentage=95.0)).passed  # >= boundary
    for override in (
        {"unit_status": "FAILED"},
        {"oracle_strength": "PROVISIONAL"},
        {"full_reference_coverage": False},
        {"human_review_required": True},
        {"match_percentage": 94.99},
        {"match_percentage": None},
        {"confidence": 0.59},
    ):
        decision = policy.validation_pass(**_pass_inputs(**override))
        assert not decision.passed, override
        assert decision.reasons


GOOD_EVIDENCE = {
    "status": "PASSED", "deployable": True, "oracle_strength": "STRONG",
    "full_reference_coverage": True, "human_review_required": False,
}


@pytest.mark.parametrize(
    "change, message",
    [
        ({"deployable": False}, "Validation did not mark this mapping deployable."),
        ({"oracle_strength": "NONE"}, "Git deployment requires STRONG oracle validation."),
        ({"full_reference_coverage": False}, "Git deployment requires full reference coverage."),
        ({"human_review_required": True}, "Git deployment is blocked because human review is required."),
        ({"unsupported_constructs": ["java"]}, "Git deployment is blocked by unsupported constructs."),
    ],
)
def test_deployment_gate_keeps_agent_messages(change, message):
    assert policy.deployment_eligibility(GOOD_EVIDENCE).passed
    decision = policy.deployment_eligibility({**GOOD_EVIDENCE, **change})
    assert decision.reasons[0] == message
    context = GitDeploymentContext.model_construct(
        validation_evidence={**GOOD_EVIDENCE, **change},
        branch_name="neuflow/m/1", repository_path="migrations", remote_url="https://x/y.git",
    )
    with pytest.raises(RuntimeError, match=message):
        GitDeploymentAgent()._validate_context(context)


# ----------------------------------------------------------- state machine


def test_state_machine_allows_the_pipeline_and_blocks_jumps():
    path = ["NOT_STARTED", "QUEUED", "CONVERTING", "CONVERTED", "VALIDATING",
            "VALIDATED", "DEPLOYMENT_QUEUED", "DEPLOYMENT_IN_PROGRESS", "DEPLOYED"]
    for old, new in zip(path, path[1:]):
        assert state_machine.is_allowed(old, new), (old, new)
    assert state_machine.is_allowed("REVIEW_REQUIRED", "AWAITING_HUMAN_REVIEW")
    assert state_machine.is_allowed("AWAITING_HUMAN_REVIEW", "CONVERTED")
    assert state_machine.is_allowed("VALIDATION_FAILED", "QUEUED")  # repair
    assert not state_machine.is_allowed("NOT_STARTED", "DEPLOYED")
    assert not state_machine.is_allowed("CONVERTING", "VALIDATED")
    assert not state_machine.is_allowed(None, "MADE_UP")


def test_state_machine_listener_warns_or_enforces(monkeypatch, caplog):
    row = ETLObjectETL(object_name="m_orders", migration_status="NOT_STARTED")
    monkeypatch.setattr(orch.settings, "harness_state_machine_mode", "enforce")
    with pytest.raises(state_machine.IllegalTransitionError):
        row.migration_status = "DEPLOYED"
    assert row.migration_status == "NOT_STARTED"

    monkeypatch.setattr(orch.settings, "harness_state_machine_mode", "warn")
    with caplog.at_level(logging.WARNING, logger="etl_cc.harness.state_machine"):
        row.migration_status = "DEPLOYED"
    assert row.migration_status == "DEPLOYED"
    assert "HARNESS_ILLEGAL_TRANSITION" in caplog.text

    row.migration_status = "QUEUED"  # legal from a resting state, no error
    assert row.migration_status == "QUEUED"


# ------------------------------------------------------------ repair loop


def test_repair_plan_is_bounded_and_stops_without_progress():
    assert not plan_repair({}, {1: "x"}, 0).eligible

    first = plan_repair({}, {1: "Match 40% below 95%"}, 2)
    assert first.eligible and first.iterations == {"1": 1}
    assert first.parent_scope[REPAIR_KEY]["1"]["iterations"] == 1

    # Same failure (numbers ignored) -> no progress -> stop.
    same = plan_repair(first.parent_scope, {1: "Match 41% below 95%"}, 2)
    assert not same.eligible and "No progress" in same.reason

    second = plan_repair(first.parent_scope, {1: "Target execution FAILED"}, 2)
    assert second.eligible and second.iterations == {"1": 2}
    third = plan_repair(second.parent_scope, {1: "Static checks FAILED"}, 2)
    assert not third.eligible and "used up" in third.reason


def test_validation_feedback_is_structured():
    [item] = validation_feedback({"failure_reason": "Match 40%", "match_percentage": 40.0})
    assert item["category"] == "VALIDATION_FAILURE"
    assert item["description"] == "Match 40%"
    assert item["validation_details"] == {"match_percentage": "40.0"}


def test_conversion_initial_feedback_merges_repair_and_reviewer_notes():
    workflow = WorkflowRunETL(scope_payload={
        "repair_feedback": {"5": [{"description": "repair"}]},
        "reviewer_feedback": {"5": [{"description": "human"}]},
    })
    feedback = conversion_service._initial_feedback(workflow, 5)
    assert [f["description"] for f in feedback] == ["repair", "human"]
    assert conversion_service._initial_feedback(workflow, 6) == []


# ------------------------------------------------------- human in the loop


class _Scalars:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return self._rows


class _ReviewSession:
    """Answers queries by the entity they select."""

    def __init__(self, objects, rows_by_entity=None):
        self.objects = objects
        self.rows_by_entity = rows_by_entity or {}
        self.added = []

    async def get(self, model, key):
        return self.objects.get((model, key))

    async def scalars(self, query):
        entity = query.column_descriptions[0]["entity"]
        return _Scalars(self.rows_by_entity.get(entity, []))

    async def scalar(self, query):
        rows = (await self.scalars(query)).all()
        return rows[0] if rows else None

    def add(self, obj):
        self.added.append(obj)

    async def flush(self):
        for obj in self.added:
            if isinstance(obj, HumanReviewETL) and obj.id is None:
                obj.id = 77


def _workflow(job_type, **kw):
    return WorkflowRunETL(job_type=job_type, approval_details={}, **kw)


def test_open_review_pauses_workflow_and_migration():
    conversion = _workflow("CONVERSION", id=10, workflow_id="CONV-1", batch_id="MIG-1",
                           job_status="RUNNING", overall_status="RUNNING", scope_payload={})
    migration = _workflow("MIGRATION", id=1, workflow_id="MIG-1", job_status="RUNNING")
    session = _ReviewSession({}, {WorkflowRunETL: [migration]})

    created = asyncio.run(review.open_review(
        session, workflow=conversion, stage="CONVERSION",
        reason_code="CRITIQUE_NOT_APPROVED", payload={"x": 1}, etl_object_id=5,
    ))
    assert created.status == "PENDING" and created.migration_workflow_id == "MIG-1"
    for row in (conversion, migration):
        assert row.job_status == review.PAUSED
        assert row.current_stage == review.AWAITING_STAGE
        assert row.approval_status == "PENDING"
    assert {e.event_type for e in session.added if isinstance(e, WorkflowEventETL)} == {
        "HUMAN_REVIEW_REQUESTED", "MIGRATION_AWAITING_HUMAN_REVIEW"}


def _conversion_review_setup():
    conversion = _workflow("CONVERSION", id=10, workflow_id="CONV-1", batch_id="MIG-1",
                           job_status="PAUSED", overall_status="PAUSED",
                           scope_payload={"etl_object_ids": [5, 6]})
    migration = _workflow("MIGRATION", id=1, workflow_id="MIG-1", job_status="PAUSED")
    mapping = ETLObjectETL(id=5, object_name="m_orders", migration_status="REVIEW_REQUIRED")
    mapping.migration_status = "AWAITING_HUMAN_REVIEW"
    artifact = GeneratedArtifactETL(validation_status="CRITIQUE_FAILED")
    item = HumanReviewETL(id=3, workflow_run_id=10, etl_object_id=5,
                          stage="CONVERSION", reason_code="CRITIQUE_NOT_APPROVED",
                          payload={}, status="PENDING")
    session = _ReviewSession(
        {(HumanReviewETL, 3): item, (WorkflowRunETL, 10): conversion, (ETLObjectETL, 5): mapping},
        {WorkflowRunETL: [migration], GeneratedArtifactETL: [artifact]},
    )
    return session, item, conversion, migration, mapping, artifact


def test_conversion_approval_accepts_code_and_requeues():
    session, item, conversion, migration, mapping, artifact = _conversion_review_setup()
    asyncio.run(review.decide(session, 3, decision="APPROVED", reviewer="ana", comment="ok"))

    assert item.status == "APPROVED" and item.reviewer == "ana" and item.decided_at
    assert mapping.migration_status == "CONVERTED"
    assert artifact.validation_status == "HUMAN_APPROVED"
    assert conversion.job_status == "QUEUED" and conversion.scope_payload["resumed"] is True
    assert migration.job_status == "RUNNING"


def test_conversion_changes_requested_carries_comment_as_feedback():
    session, item, conversion, migration, mapping, _ = _conversion_review_setup()
    asyncio.run(review.decide(session, 3, decision="CHANGES_REQUESTED",
                              reviewer="ana", comment="Use a left join"))
    assert mapping.migration_status == "QUEUED"
    [note] = conversion.scope_payload["reviewer_feedback"]["5"]
    assert note["description"] == "Use a left join"
    assert conversion_service._initial_feedback(conversion, 5)[0]["category"] == "HUMAN_REVIEW"


def test_conversion_rejection_fails_workflow_and_migration():
    session, item, conversion, migration, mapping, _ = _conversion_review_setup()
    session.rows_by_entity[ETLObjectETL] = []
    asyncio.run(review.decide(session, 3, decision="REJECTED", reviewer="ana", comment="wrong"))
    assert mapping.migration_status == "CONVERSION_FAILED"
    assert conversion.job_status == "FAILED" and migration.job_status == "FAILED"
    assert "Rejected by reviewer" in migration.failure_reason


def test_review_decision_rules():
    session, item, *_ = _conversion_review_setup()
    with pytest.raises(review.ReviewDecisionError, match="comment is required"):
        asyncio.run(review.decide(session, 3, decision="CHANGES_REQUESTED", reviewer=None, comment=" "))
    item.stage = "VALIDATION"
    with pytest.raises(review.ReviewDecisionError, match="not allowed"):
        asyncio.run(review.decide(session, 3, decision="APPROVED", reviewer=None, comment=None))
    item.status = "REJECTED"
    with pytest.raises(review.ReviewDecisionError, match="already"):
        asyncio.run(review.decide(session, 3, decision="REJECTED", reviewer=None, comment=None))
    with pytest.raises(review.ReviewDecisionError, match="not found"):
        asyncio.run(review.decide(session, 999, decision="REJECTED", reviewer=None, comment=None))


def test_validation_changes_requested_queues_repair(monkeypatch):
    validation = _workflow("VALIDATION", id=20, workflow_id="VAL-1", batch_id="MIG-1",
                           job_status="PAUSED", scope_payload={})
    migration = _workflow("MIGRATION", id=1, workflow_id="MIG-1", job_status="PAUSED")
    mapping = ETLObjectETL(id=5, object_name="m", migration_status="AWAITING_HUMAN_REVIEW")
    item = HumanReviewETL(id=4, workflow_run_id=20, stage="VALIDATION",
                          reason_code="VALIDATION_NOT_REPAIRABLE", status="PENDING",
                          payload={"etl_object_ids": [5], "feedback": {"5": [{"description": "parity"}]}})
    session = _ReviewSession(
        {(HumanReviewETL, 4): item, (WorkflowRunETL, 20): validation},
        {WorkflowRunETL: [migration], ETLObjectETL: [mapping]},
    )
    calls = []

    async def fake_queue(session, **kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(review, "queue_repair_conversion", fake_queue)
    asyncio.run(review.decide(session, 4, decision="CHANGES_REQUESTED", reviewer="ana", comment="cast to decimal"))

    [call] = calls
    assert call["trigger"] == "HUMAN_REVIEW" and call["parent"] is migration
    assert [f["description"] for f in call["feedback"][5]] == ["parity", "cast to decimal"]


# -------------------------------------------------------- graph handoff


def test_graph_routes_handoff_to_end_without_failing():
    assert orch.after_conversion({"handoff": True}) == "handoff"
    assert orch.after_conversion({"failed": True}) == "failed"
    assert orch.after_validation({"handoff": True, "failed": True}) == "handoff"
    assert orch.after_validation({"deployable": True, "deployment_queued": False}) == "complete"
    assert orch.GRAPH_VERSION == "3.0.0"
    assert "handoff" in orch.MIGRATION_GRAPH.get_graph().nodes


def test_conversion_node_hands_off_when_paused(monkeypatch):
    async def run(run_id):
        return None

    async def paused(workflow_id):
        return WorkflowRunETL(overall_status=review.PAUSED)

    monkeypatch.setattr(orch.conversion_service, "execute_conversion_workflow", run)
    monkeypatch.setattr(orch, "_workflow", paused)
    result = asyncio.run(orch.conversion_node(
        {"migration_id": "MIG-1", "conversion_run_id": 1, "conversion_workflow_id": "CONV-1"}))
    assert result["handoff"] is True and not result.get("failed")


# ----------------------------------------------------------- observability


class _HeartbeatSession:
    store: dict = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get(self, model, key):
        return self.store.get(key)

    def add(self, row):
        self.store[row.worker_id] = row

    async def commit(self):
        return None


def test_heartbeat_upserts_and_throttles(monkeypatch):
    monkeypatch.setattr(observability.settings, "harness_heartbeat_interval_seconds", 30)
    monkeypatch.setattr(observability, "_last_heartbeat", {})
    _HeartbeatSession.store = {}

    async def scenario():
        beat = observability.write_heartbeat
        return [
            await beat("TEST_WORKER", session_factory=_HeartbeatSession, now_monotonic=0.0),
            await beat("TEST_WORKER", session_factory=_HeartbeatSession, now_monotonic=10.0),
            await beat("TEST_WORKER", session_factory=_HeartbeatSession, now_monotonic=40.0),
        ]

    assert asyncio.run(scenario()) == [True, False, True]
    [row] = _HeartbeatSession.store.values()
    assert isinstance(row, WorkerHeartbeatETL) and row.process_name == "TEST_WORKER"


def test_heartbeat_failure_never_raises(monkeypatch):
    monkeypatch.setattr(observability.settings, "harness_heartbeat_interval_seconds", 30)
    monkeypatch.setattr(observability, "_last_heartbeat", {})

    def broken():
        raise RuntimeError("db down")

    assert asyncio.run(observability.write_heartbeat("W", session_factory=broken)) is False


class _ReaperSession:
    def __init__(self, stuck, parent):
        self.stuck, self.parent, self.added, self.committed = stuck, parent, [], False

    async def scalars(self, query):
        return _Scalars(self.stuck)

    async def scalar(self, query):
        return self.parent

    def add(self, obj):
        self.added.append(obj)

    async def commit(self):
        self.committed = True


def test_reaper_fails_stuck_job_and_parent():
    now = datetime(2026, 12, 21, tzinfo=timezone.utc)
    job = WorkflowRunETL(id=9, workflow_id="VAL-9", job_type="VALIDATION", batch_id="MIG-1",
                         job_status="RUNNING", updated_at=now - timedelta(hours=7))
    parent = WorkflowRunETL(workflow_id="MIG-1", job_type="MIGRATION", job_status="RUNNING")
    session = _ReaperSession([job], parent)

    assert asyncio.run(observability.reap_stuck_jobs(session, 3600, now)) == ["VAL-9"]
    assert job.job_status == "FAILED" and job.failure_stage == "HARNESS_REAPER"
    assert parent.job_status == "FAILED"
    assert session.added[0].event_type == "HARNESS_STUCK_JOB_FAILED" and session.committed
    assert asyncio.run(observability.reap_stuck_jobs(session, 0, now)) == []


def test_trace_manifest_summary_lists_only_changed_sections():
    summary = observability._manifest_summary({
        "total_tokens": 10, "budget_tokens": 5, "over_budget": True,
        "sections": [{"name": "a", "status": "INCLUDED"},
                     {"name": "b", "status": "DROPPED", "reasons": ["prompt over budget"]}],
    })
    assert summary["changed_sections"] == [
        {"name": "b", "status": "DROPPED", "reasons": ["prompt over budget"]}]
    assert observability._manifest_summary({}) is None
