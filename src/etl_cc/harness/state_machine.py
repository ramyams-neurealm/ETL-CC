"""Allowed ``etl_object_etl.migration_status`` transitions.

The table below is the single definition of how a mapping may move through
the pipeline. It is checked on every assignment through a SQLAlchemy attribute
listener (``install``), so no call site can skip it.

``HARNESS_STATE_MACHINE_MODE``:
- ``warn`` (default): an illegal transition is logged and still written, so
  existing flows keep working while violations are found.
- ``enforce``: an illegal transition raises ``IllegalTransitionError`` and is
  never written.
- ``off``: no checks.
"""
from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import event

logger = logging.getLogger("etl_cc.harness.state_machine")

MACHINE_VERSION = "migration-status-v1"

# States a mapping can rest in between workflows; any of them may be re-queued.
RESTING = {
    "NOT_STARTED",
    "CONVERTED",
    "REVIEW_REQUIRED",
    "CONVERSION_FAILED",
    "VALIDATED",
    "VALIDATION_FAILED",
    "DEPLOYED",
    "DEPLOYMENT_FAILED",
    "AWAITING_HUMAN_REVIEW",
}

# target status -> statuses it may be entered from
ALLOWED_FROM: dict[str, set[str]] = {
    "NOT_STARTED": set(),
    "QUEUED": set(RESTING),
    "CONVERTING": {"QUEUED"},
    "CONVERTED": {"CONVERTING", "AWAITING_HUMAN_REVIEW"},
    "REVIEW_REQUIRED": {"CONVERTING"},
    "CONVERSION_FAILED": {"QUEUED", "CONVERTING", "AWAITING_HUMAN_REVIEW"},
    "AWAITING_HUMAN_REVIEW": {
        "CONVERTING",
        "REVIEW_REQUIRED",
        "VALIDATING",
        "VALIDATION_FAILED",
    },
    "VALIDATING": {
        "CONVERTED",
        "VALIDATED",
        "VALIDATION_FAILED",
        "DEPLOYED",
        "DEPLOYMENT_FAILED",
        "DEPLOYMENT_QUEUED",
    },
    "VALIDATED": {"VALIDATING"},
    "VALIDATION_FAILED": {"VALIDATING", "CONVERTED", "AWAITING_HUMAN_REVIEW"},
    "DEPLOYMENT_QUEUED": {"VALIDATED", "DEPLOYED", "DEPLOYMENT_FAILED"},
    "DEPLOYMENT_IN_PROGRESS": {"DEPLOYMENT_QUEUED", "VALIDATED"},
    "DEPLOYED": {"DEPLOYMENT_IN_PROGRESS"},
    "DEPLOYMENT_FAILED": {
        "DEPLOYMENT_IN_PROGRESS",
        "DEPLOYMENT_QUEUED",
        "VALIDATED",
    },
}
STATUSES = frozenset(ALLOWED_FROM)


class IllegalTransitionError(ValueError):
    """A migration_status change that the state machine does not allow."""


def is_allowed(old: str | None, new: str) -> bool:
    if new not in STATUSES:
        return False
    if old is None or old == new:
        return True
    return old in ALLOWED_FROM[new]


def check(old: str | None, new: str, *, mode: str, subject: str = "") -> None:
    """Apply the configured mode to one transition."""
    if mode == "off" or is_allowed(old, new):
        return
    message = f"Illegal migration_status transition {old} -> {new}"
    if subject:
        message += f" for {subject}"
    if mode == "enforce":
        raise IllegalTransitionError(message)
    logger.warning("HARNESS_ILLEGAL_TRANSITION %s", message)


def install(model: Any, mode_getter) -> None:
    """Attach the check to ``model.migration_status`` (idempotent)."""
    if getattr(model, "_harness_state_machine_installed", False):
        return

    # SessionFactory uses expire_on_commit=False, so the old value is normally
    # loaded. When it is not (NO_VALUE), the transition is treated as a first
    # assignment rather than forcing a lazy load inside an async session.
    @event.listens_for(model.migration_status, "set", retval=True)
    def _on_set(target, value, oldvalue, initiator):  # noqa: ANN001
        old = oldvalue if isinstance(oldvalue, str) else None
        subject = getattr(target, "object_name", None) or ""
        check(old, value, mode=mode_getter(), subject=subject)
        return value

    model._harness_state_machine_installed = True
