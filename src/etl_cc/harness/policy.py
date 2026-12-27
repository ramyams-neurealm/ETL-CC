"""Single home for every pass/fail gate in the pipeline.

Each gate is a pure function returning a ``GateDecision``. Callers decide what
to do with a failed decision (raise, mark a status), but the rule itself lives
here once, so automatic and manual paths cannot drift apart.

Gates:
- ``conversion_readiness``  — may this mapping be converted?
- ``validation_pass``       — did validation pass (the ``passed = (`` rule)?
- ``deployment_eligibility``— may this validation evidence be deployed?
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

POLICY_VERSION = "policy-v1"


@dataclass(frozen=True)
class GateDecision:
    gate: str
    passed: bool
    reasons: list[str] = field(default_factory=list)
    evidence: dict[str, Any] = field(default_factory=dict)
    policy_version: str = POLICY_VERSION

    def as_dict(self) -> dict[str, Any]:
        return {
            "gate": self.gate,
            "passed": self.passed,
            "reasons": list(self.reasons),
            "evidence": dict(self.evidence),
            "policy_version": self.policy_version,
        }


def conversion_readiness(
    *,
    discovery_status: str | None,
    has_dependency_cycle: bool,
    migration_wave: int | None,
    gliner_enforced: bool = False,
    gliner_decision: str | None = None,
) -> GateDecision:
    """A mapping converts only when analysed, acyclic, scheduled and (if
    GLiNER is enforced) marked AUTO_CONVERT."""
    reasons = []
    if discovery_status != "ANALYZED":
        reasons.append("Discovery has not analysed this mapping.")
    if has_dependency_cycle:
        reasons.append("Mapping is in a dependency cycle.")
    if migration_wave is None:
        reasons.append("Mapping has no migration wave.")
    if gliner_enforced and gliner_decision != "AUTO_CONVERT":
        reasons.append("GLiNER did not return AUTO_CONVERT.")
    return GateDecision(
        "CONVERSION_READINESS",
        not reasons,
        reasons,
        {
            "discovery_status": discovery_status,
            "has_dependency_cycle": bool(has_dependency_cycle),
            "migration_wave": migration_wave,
            "gliner_enforced": gliner_enforced,
            "gliner_decision": gliner_decision,
        },
    )


def validation_pass(
    *,
    static_status: str,
    unit_status: str,
    synthetic_status: str,
    reference_status: str,
    oracle_strength: str,
    full_reference_coverage: bool,
    human_review_required: bool,
    target_status: str,
    match_percentage: float | None,
    minimum_functional_parity: float,
    confidence: float,
    confidence_threshold: float,
) -> GateDecision:
    """Every check passed, the oracle is STRONG with full coverage, no review
    flag, and parity and confidence meet their thresholds."""
    reasons = []
    for name, status in (
        ("Static checks", static_status),
        ("Unit tests", unit_status),
        ("Synthetic data", synthetic_status),
        ("Reference execution", reference_status),
        ("Target execution", target_status),
    ):
        if status != "PASSED":
            reasons.append(f"{name} {status}.")
    if oracle_strength != "STRONG":
        reasons.append(f"Reference oracle is {oracle_strength}, not STRONG.")
    if not full_reference_coverage:
        reasons.append("Reference coverage is incomplete.")
    if human_review_required:
        reasons.append("Human review is required.")
    required_match = minimum_functional_parity * 100
    if match_percentage is None:
        reasons.append("MatchFlow comparison did not run.")
    elif match_percentage < required_match:
        reasons.append(
            f"Match {match_percentage:.2f}% is below {required_match:.2f}%."
        )
    if confidence < confidence_threshold:
        reasons.append(
            f"Confidence {confidence:.2f} is below {confidence_threshold:.2f}."
        )
    return GateDecision(
        "VALIDATION_PASS",
        not reasons,
        reasons,
        {
            "oracle_strength": oracle_strength,
            "match_percentage": match_percentage,
            "minimum_functional_parity": minimum_functional_parity,
            "confidence": confidence,
            "confidence_threshold": confidence_threshold,
        },
    )


# Messages are kept identical to the pre-policy GitDeploymentAgent errors.
_DEPLOY_RULES: tuple[tuple[str, Any], ...] = (
    (
        "Validation did not mark this mapping deployable.",
        lambda e: e.get("status") == "PASSED" and bool(e.get("deployable")),
    ),
    (
        "Git deployment requires STRONG oracle validation.",
        lambda e: e.get("oracle_strength") == "STRONG",
    ),
    (
        "Git deployment requires full reference coverage.",
        lambda e: bool(e.get("full_reference_coverage")),
    ),
    (
        "Git deployment is blocked because human review is required.",
        lambda e: not e.get("human_review_required"),
    ),
    (
        "Git deployment is blocked by unsupported constructs.",
        lambda e: not e.get("unsupported_constructs"),
    ),
)


def deployment_eligibility(evidence: dict[str, Any] | None) -> GateDecision:
    """Validation evidence (the VALIDATION_AGENT response) may be deployed."""
    evidence = evidence or {}
    reasons = [message for message, rule in _DEPLOY_RULES if not rule(evidence)]
    return GateDecision(
        "DEPLOYMENT_ELIGIBILITY",
        not reasons,
        reasons,
        {
            key: evidence.get(key)
            for key in (
                "status",
                "deployable",
                "oracle_strength",
                "full_reference_coverage",
                "human_review_required",
            )
        },
    )
