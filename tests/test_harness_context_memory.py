"""Harness context management and memory management (offline)."""
import asyncio
import os
import time

import pytest

from etl_cc import conversion_service, langgraph_orchestrator
from etl_cc.agents.conversion_agent import ConversionAgent
from etl_cc.harness import housekeeping
from etl_cc.harness.context_builder import (
    TRIM_MARKER,
    ContextBuilder,
    ContextSection,
    trim_to_tokens,
)
from etl_cc.harness.memory import (
    MEMORY_KEY,
    failure_fingerprint,
    get_mapping_memory,
    is_repeating_failure,
    load_mapping_history,
    record_attempt,
)
from etl_cc.harness.tokens import count_json_tokens
from etl_cc.models import AgentResponseETL


# --------------------------------------------------------------- context


def _status(manifest, name):
    return next(s for s in manifest["sections"] if s["name"] == name)


def test_under_budget_payload_is_unchanged_and_manifest_complete():
    sections = [
        ContextSection("mapping", {"name": "m_orders"}, priority=0, required=True),
        ContextSection("lineage", {"edges": [1, 2, 3]}, priority=30),
    ]
    built = ContextBuilder(10_000).build(sections)

    assert built.payload == {"mapping": {"name": "m_orders"}, "lineage": {"edges": [1, 2, 3]}}
    assert built.manifest["over_budget"] is False
    for section in built.manifest["sections"]:
        assert section["status"] == "INCLUDED"
        assert section["original_hash"] == section["final_hash"]
        assert section["final_tokens"] == section["original_tokens"] > 0


def test_over_budget_drops_least_important_optional_section_first():
    big = {"text": "word " * 400}
    sections = [
        ContextSection("mapping", {"name": "m"}, priority=0, required=True),
        ContextSection("discovery", big, priority=20),
        ContextSection("knowledge", big, priority=60),
    ]
    budget = count_json_tokens({"mapping": {"name": "m"}, "discovery": big}) + 10
    built = ContextBuilder(budget).build(sections)

    assert "knowledge" not in built.payload
    assert "discovery" in built.payload
    assert _status(built.manifest, "knowledge")["status"] == "DROPPED"
    assert _status(built.manifest, "knowledge")["reasons"] == ["prompt over budget"]
    assert built.manifest["total_tokens"] <= budget


def test_required_sections_are_kept_and_flagged_over_budget():
    built = ContextBuilder(5).build(
        [ContextSection("mapping", {"text": "word " * 100}, required=True)]
    )
    assert "mapping" in built.payload
    assert built.manifest["over_budget"] is True


def test_fixed_prompt_text_counts_against_budget():
    sections = [ContextSection("extra", {"text": "word " * 50}, priority=90)]
    assert "extra" in ContextBuilder(1_000).build(sections).payload
    tight = ContextBuilder(1_000, fixed_prompt_text="word " * 1_000).build(sections)
    assert "extra" not in tight.payload


def test_feedback_cap_keeps_most_recent_items():
    feedback = [{"attempt": i, "error": "contract failed " * 20} for i in range(10)]
    one_item = count_json_tokens([feedback[0]])
    built = ContextBuilder(100_000).build(
        [ContextSection("feedback", feedback, trim="keep_tail", max_tokens=one_item * 3)]
    )
    kept = built.payload["feedback"]
    assert 0 < len(kept) < 10
    assert kept[-1]["attempt"] == 9  # newest survives
    assert _status(built.manifest, "feedback")["status"] == "TRIMMED"


def test_head_tail_trim_keeps_both_ends_within_cap():
    text = "START " + "middle " * 500 + " END"
    trimmed = trim_to_tokens(text, 40, "head_tail")
    assert trimmed.startswith("START") and trimmed.endswith("END")
    assert TRIM_MARKER in trimmed
    assert count_json_tokens(trimmed) <= 40


def test_build_is_deterministic():
    sections = [
        ContextSection("a", ["x " * 50] * 20, priority=10, trim="keep_head"),
        ContextSection("b", {"k": "y " * 300}, priority=20),
    ]
    first = ContextBuilder(400).build(sections)
    second = ContextBuilder(400).build(sections)
    assert first.payload == second.payload
    assert first.manifest == second.manifest


def test_duplicate_section_names_are_rejected():
    with pytest.raises(ValueError):
        ContextBuilder(100).build([ContextSection("a", 1), ContextSection("a", 2)])


def _evidence_without_rag():
    return {
        "canonical_mapping": {"mapping_name": "m_orders"},
        "discovery": {"business_rules": ["r1"]},
        "lineage": {"edges": []},
        "dependencies": {},
        "critique_feedback": [],
        "requirements": {"target_platform": "DATABRICKS"},
    }


def test_conversion_evidence_matches_pre_harness_shape_under_budget():
    agent = ConversionAgent("INFORMATICA")
    base = _evidence_without_rag()
    rag = {"retrieved_items": []}
    evidence = agent._build_evidence(base, rag, [], None, "system prompt")

    assert evidence == {**base, "approved_knowledge": rag}
    assert agent.context_manifest["builder_version"] == "context-builder-v1"
    assert "prior_attempt_history" not in evidence


def test_conversion_evidence_includes_history_when_supplied():
    agent = ConversionAgent("INFORMATICA")
    history = [{"agent_name": "CRITIQUE_AGENT", "lesson": "missing alias"}]
    evidence = agent._build_evidence(
        _evidence_without_rag(), {"retrieved_items": []}, [], history, "system"
    )
    assert evidence["prior_attempt_history"] == history
    names = [s["name"] for s in agent.context_manifest["sections"]]
    assert "prior_attempt_history" in names


def test_context_manifest_is_copied_to_audit_row():
    audit = AgentResponseETL()
    agent = ConversionAgent("INFORMATICA")
    agent.context_manifest = {"builder_version": "context-builder-v1"}
    conversion_service._store_context_manifest(audit, agent)
    assert audit.context_manifest == {"builder_version": "context-builder-v1"}

    untouched = AgentResponseETL()
    conversion_service._store_context_manifest(untouched, object())
    assert untouched.context_manifest is None


# ---------------------------------------------------------------- memory


def test_record_attempt_returns_new_bounded_payload():
    original = {"etl_object_ids": [7]}
    payload = original
    for attempt in range(1, 6):
        payload = record_attempt(
            payload, 7, stage="CONVERSION_CONTRACT", attempt=attempt,
            outcome="FAILED", error=f"missing alias on line {attempt}",
            max_entries=3,
        )
    assert MEMORY_KEY not in original  # caller's dict not mutated
    attempts = get_mapping_memory(payload, 7)["attempts"]
    assert [a["attempt"] for a in attempts] == [3, 4, 5]
    assert payload["etl_object_ids"] == [7]


def test_fingerprint_ignores_numbers_case_and_spacing():
    assert failure_fingerprint("Error on line 12") == failure_fingerprint("error  on LINE 99")
    assert failure_fingerprint("missing alias") != failure_fingerprint("bad join")


def test_repeating_failure_detects_no_progress():
    payload = record_attempt({}, 1, stage="CRITIQUE", attempt=1, outcome="REVISE",
                             findings=[{"category": "LOGIC", "description": "join key 1"}])
    assert not is_repeating_failure(get_mapping_memory(payload, 1))
    payload = record_attempt(payload, 1, stage="CRITIQUE", attempt=2, outcome="REVISE",
                             findings=[{"category": "LOGIC", "description": "join key 2"}])
    assert is_repeating_failure(get_mapping_memory(payload, 1))
    payload = record_attempt(payload, 1, stage="CRITIQUE", attempt=3, outcome="PASS")
    # A pass carries no fingerprint, so the last two failures still match.
    assert get_mapping_memory(payload, 1)["attempts"][-1]["outcome"] == "PASS"


class _Scalars:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return self._rows


class _HistorySession:
    def __init__(self, rows):
        self.rows = rows
        self.query = None

    async def scalars(self, query):
        self.query = query
        return _Scalars(self.rows)


def _row(agent, status, **kwargs):
    return AgentResponseETL(
        workflow_run_id=kwargs.pop("workflow_run_id", 1),
        agent_name=agent, status=status, attempt_number=1,
        response_payload=kwargs.pop("response_payload", {}), **kwargs,
    )


def test_mapping_history_keeps_failures_and_rejections_only():
    rows = [
        _row("CRITIQUE_AGENT", "COMPLETED", response_payload={"decision": "PASS"}),
        _row("CRITIQUE_AGENT", "COMPLETED", response_payload={
            "decision": "REVISE", "issues": [{"description": "alias missing"}]}),
        _row("CONVERSION_AGENT", "FAILED", error_message="contract failed at 3"),
        _row("CONVERSION_AGENT", "FAILED", error_message="contract failed at 4"),  # duplicate
        _row("FUNCTIONAL_PARITY_AGENT", "FAILED", response_payload={
            "failure_reasons": ["match 40% below 95%"]}),
    ]
    session = _HistorySession(rows)
    history = asyncio.run(load_mapping_history(session, 9, exclude_workflow_run_id=2))

    assert [h["agent_name"] for h in history] == [
        "CRITIQUE_AGENT", "CONVERSION_AGENT", "FUNCTIONAL_PARITY_AGENT"]
    assert history[0]["lesson"] == "alias missing"
    assert "workflow_run_id" in str(session.query)


def test_mapping_history_respects_limit_and_zero():
    rows = [_row("CONVERSION_AGENT", "FAILED", error_message=f"error {c}") for c in "abcdef"]
    assert len(asyncio.run(load_mapping_history(_HistorySession(rows), 9, max_items=2))) == 2
    assert asyncio.run(load_mapping_history(_HistorySession(rows), 9, max_items=0)) == []


# ---------------------------------------------------------- housekeeping


def test_stale_workspaces_are_removed_and_fresh_ones_kept(tmp_path):
    old = tmp_path / "github" / "SRC-old"
    fresh = tmp_path / "github" / "SRC-new"
    old.mkdir(parents=True)
    fresh.mkdir(parents=True)
    (old / "mapping.xml").write_text("<x/>")
    week_ago = time.time() - 7 * 86400
    os.utime(old, (week_ago, week_ago))

    removed = housekeeping.purge_stale_workspaces(tmp_path, 86400)

    assert removed == [str(old.resolve())]
    assert not old.exists() and fresh.exists()
    assert housekeeping.purge_stale_workspaces(tmp_path, 0) == []
    assert housekeeping.purge_stale_workspaces(tmp_path / "missing", 60) == []


class _SessionContext:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, *exc):
        return False


def test_orchestrator_housekeeping_runs_once_per_interval(monkeypatch):
    calls = []

    async def fake_run(session, **kwargs):
        calls.append(kwargs)
        return {"source_snapshots_deleted": 0}

    monkeypatch.setattr(langgraph_orchestrator, "run_housekeeping", fake_run)
    monkeypatch.setattr(langgraph_orchestrator, "SessionFactory", _SessionContext)
    monkeypatch.setattr(langgraph_orchestrator, "_last_housekeeping_monotonic", None)
    monkeypatch.setattr(
        langgraph_orchestrator.settings, "harness_housekeeping_interval_seconds", 100
    )

    async def scenario():
        run = langgraph_orchestrator.maybe_run_housekeeping
        return [await run(0.0), await run(50.0), await run(150.0)]

    assert asyncio.run(scenario()) == [True, False, True]
    assert len(calls) == 2


def test_orchestrator_housekeeping_failure_does_not_raise(monkeypatch):
    async def boom(session, **kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(langgraph_orchestrator, "run_housekeeping", boom)
    monkeypatch.setattr(langgraph_orchestrator, "SessionFactory", _SessionContext)
    monkeypatch.setattr(langgraph_orchestrator, "_last_housekeeping_monotonic", None)
    monkeypatch.setattr(
        langgraph_orchestrator.settings, "harness_housekeeping_interval_seconds", 100
    )
    assert asyncio.run(langgraph_orchestrator.maybe_run_housekeeping(0.0)) is True


def test_housekeeping_disabled_with_zero_interval(monkeypatch):
    monkeypatch.setattr(
        langgraph_orchestrator.settings, "harness_housekeeping_interval_seconds", 0
    )
    assert asyncio.run(langgraph_orchestrator.maybe_run_housekeeping(0.0)) is False
