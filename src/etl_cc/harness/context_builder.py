"""Token-budgeted, deterministic prompt context assembly.

An agent describes its prompt evidence as typed ``ContextSection`` objects.
``ContextBuilder.build`` returns the evidence payload that goes into the prompt
plus a manifest that records, per section, its token cost, whether it was
included, trimmed or dropped, why, and a content hash. The manifest is stored
on the agent's ``agent_response_etl`` row so any prompt can be reconstructed.

Rules (all deterministic, no LLM involved):
1. A section's own ``max_tokens`` cap is applied first.
2. While the whole prompt exceeds the budget, the least important optional
   section (highest ``priority`` number) is trimmed, or dropped if it cannot be
   trimmed far enough.
3. Required sections are never dropped. If required sections alone exceed the
   budget, the prompt is sent anyway and the manifest says ``over_budget``.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from etl_cc.harness.tokens import content_hash, count_json_tokens, count_tokens

BUILDER_VERSION = "context-builder-v1"
TRIM_MARKER = " …[trimmed]… "

TrimStrategy = Literal["none", "keep_head", "keep_tail", "head_tail"]


@dataclass
class ContextSection:
    """One named block of prompt evidence."""

    name: str
    payload: Any
    priority: int = 50
    """Lower is more important. Optional sections are removed highest first."""
    required: bool = False
    max_tokens: int | None = None
    trim: TrimStrategy = "none"
    """How to shrink the payload: lists lose items, strings lose characters."""


@dataclass
class BuiltContext:
    payload: dict[str, Any]
    manifest: dict[str, Any]


@dataclass
class _State:
    section: ContextSection
    payload: Any
    original_tokens: int
    status: str = "INCLUDED"
    reasons: list[str] = field(default_factory=list)


def _trimmable(payload: Any, strategy: TrimStrategy) -> bool:
    if strategy == "none":
        return False
    return isinstance(payload, (list, str)) and len(payload) > 0


def _cut(payload: Any, keep: int, strategy: TrimStrategy) -> Any:
    """Keep ``keep`` units (list items or characters) using the strategy."""
    if isinstance(payload, list):
        if strategy == "keep_tail":
            return payload[len(payload) - keep:] if keep else []
        if strategy == "head_tail" and keep >= 2:
            head = (keep + 1) // 2
            return payload[:head] + payload[len(payload) - (keep - head):]
        return payload[:keep]
    text = str(payload)
    if keep >= len(text):
        return text
    if strategy == "keep_tail":
        return text[len(text) - keep:]
    if strategy == "head_tail":
        head = keep // 2
        return text[:head] + TRIM_MARKER + text[len(text) - (keep - head):]
    return text[:keep]


def trim_to_tokens(payload: Any, max_tokens: int, strategy: TrimStrategy) -> Any:
    """Largest deterministic cut of ``payload`` whose JSON costs <= max_tokens.

    Returns the payload unchanged when it already fits, and an empty value of
    the same type when nothing fits.
    """
    if count_json_tokens(payload) <= max_tokens:
        return payload
    if not _trimmable(payload, strategy):
        return payload
    low, high = 0, len(payload)  # binary search on units kept
    while low < high:
        mid = (low + high + 1) // 2
        if count_json_tokens(_cut(payload, mid, strategy)) <= max_tokens:
            low = mid
        else:
            high = mid - 1
    return _cut(payload, low, strategy)


def _is_empty(payload: Any) -> bool:
    return payload in ([], "", {}, None)


class ContextBuilder:
    """Assemble prompt evidence under a token budget."""

    def __init__(self, budget_tokens: int, *, fixed_prompt_text: str = "") -> None:
        self.budget_tokens = int(budget_tokens)
        self.fixed_tokens = count_tokens(fixed_prompt_text)

    def build(self, sections: list[ContextSection]) -> BuiltContext:
        names = [item.name for item in sections]
        if len(set(names)) != len(names):
            raise ValueError(f"Duplicate context section names: {names}")

        states = [
            _State(item, item.payload, count_json_tokens(item.payload))
            for item in sections
        ]

        for state in states:
            cap = state.section.max_tokens
            if cap is None or state.original_tokens <= cap:
                continue
            trimmed = trim_to_tokens(state.payload, cap, state.section.trim)
            if count_json_tokens(trimmed) <= cap and not _is_empty(trimmed):
                state.payload = trimmed
                state.status = "TRIMMED"
                state.reasons.append(f"section cap {cap} tokens")
            elif state.section.required:
                state.reasons.append(f"over section cap {cap} tokens; required")
            else:
                state.status = "DROPPED"
                state.reasons.append(f"over section cap {cap} tokens")

        def assembled() -> dict[str, Any]:
            return {
                s.section.name: s.payload for s in states if s.status != "DROPPED"
            }

        def total() -> int:
            return self.fixed_tokens + count_json_tokens(assembled())

        current = total()
        # Least important first: highest priority number, then name for ties.
        candidates = sorted(
            (s for s in states if not s.section.required),
            key=lambda s: (-s.section.priority, s.section.name),
        )
        for state in candidates:
            if current <= self.budget_tokens:
                break
            if state.status == "DROPPED":
                continue
            overflow = current - self.budget_tokens
            own = count_json_tokens(state.payload)
            # Small margin: tokens at section boundaries are not exactly additive.
            target = own - overflow - 4
            trimmed = (
                trim_to_tokens(state.payload, target, state.section.trim)
                if target > 0
                else None
            )
            if (
                trimmed is not None
                and not _is_empty(trimmed)
                and count_json_tokens(trimmed) <= target
            ):
                state.payload = trimmed
                state.status = "TRIMMED"
                state.reasons.append("prompt over budget")
            else:
                state.status = "DROPPED"
                state.reasons.append("prompt over budget")
            current = total()

        payload = assembled()
        manifest = {
            "builder_version": BUILDER_VERSION,
            "budget_tokens": self.budget_tokens,
            "fixed_prompt_tokens": self.fixed_tokens,
            "total_tokens": current,
            "over_budget": current > self.budget_tokens,
            "sections": [
                {
                    "name": s.section.name,
                    "priority": s.section.priority,
                    "required": s.section.required,
                    "status": s.status,
                    "reasons": s.reasons,
                    "original_tokens": s.original_tokens,
                    "final_tokens": (
                        0 if s.status == "DROPPED" else count_json_tokens(s.payload)
                    ),
                    "original_hash": content_hash(s.section.payload),
                    "final_hash": (
                        None if s.status == "DROPPED" else content_hash(s.payload)
                    ),
                }
                for s in states
            ],
        }
        return BuiltContext(payload=payload, manifest=manifest)
