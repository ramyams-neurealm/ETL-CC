from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Any

from logquill import JSONFormatter, Level, LogRecord, Logger, RedactPlugin, Transport
from pydantic import ValidationError


_REDACT_KEYS = {
    "password",
    "passwd",
    "authorization",
    "api_key",
    "apikey",
    "client_secret",
    "access_token",
    "refresh_token",
    "credential",
    "encryption_key",
    "secret_value",
    "credential_ciphertext",
    "secret",
    "token",
}


def _configured_level() -> Any:
    level = os.environ.get("ETL_CC_LOG_LEVEL")
    if level is not None:
        return level
    try:
        from etl_cc.config import settings
    except (ImportError, ValidationError):
        return "INFO"
    return getattr(settings, "log_level", "INFO")


def _resolve_level(level: Any) -> Level:
    if isinstance(level, Level):
        return level
    if isinstance(level, int) and not isinstance(level, bool):
        try:
            return Level(level)
        except ValueError:
            return Level.INFO
    if isinstance(level, str):
        normalized = level.strip().upper()
        normalized = {"WARNING": "WARN", "CRITICAL": "FATAL"}.get(
            normalized, normalized
        )
        try:
            return Level[normalized]
        except KeyError:
            pass
    return Level.INFO


class _ETLLoggingTransport(Transport):
    def __init__(self, logger: logging.Logger) -> None:
        super().__init__(formatter=JSONFormatter())
        self._logger = logger

    def write(self, formatted: str, record: LogRecord) -> None:
        from etl_cc.logging_config import (
            _compact_event_fields,
            _flush,
            _format_fields,
            banner,
            log_event,
            metric,
            stage_completed,
            stage_failed,
            stage_started,
            stage_warning,
            sanitize,
        )

        fields = dict(record["meta"])
        kind = fields.pop("_etl_log_kind", "event")
        stage = fields.pop("_etl_stage", "UNKNOWN_STAGE")
        event = record["message"]

        if kind == "stage_start":
            stage_started(self._logger, stage, **fields)
        elif kind == "stage_end":
            stage_completed(self._logger, stage, **fields)
        elif kind == "stage_warn":
            fields.pop("message", None)
            stage_warning(self._logger, stage, event, **fields)
        elif kind == "stage_err":
            error = fields.pop("error", None)
            stage_failed(self._logger, stage, error, **fields)
        elif kind == "metric":
            metric(self._logger, stage, **fields)
        elif kind == "banner":
            banner(self._logger, event, **fields)
        elif kind == "exception":
            stack = fields.pop("stack", None)
            compact = _compact_event_fields(event, fields)
            self._logger.error("%s | %s", event, _format_fields(compact))
            if stack is not None:
                self._logger.debug("%s traceback=%s", event, sanitize(stack))
            _flush()
        else:
            log_event(self._logger, event, **fields)


def get_agent_logger(agent_name: str) -> Logger:
    from etl_cc.logging_config import configure_logging

    return Logger(
        agent_name,
        level=_resolve_level(_configured_level()),
        transports=[_ETLLoggingTransport(configure_logging(agent_name))],
        plugins=[RedactPlugin(keys=_REDACT_KEYS)],
        async_dispatch=False,
    )


@dataclass(frozen=True)
class LogQuillContext:
    """Immutable logging context shared across agent calls."""

    workflow_id: str | None = None
    mapping_name: str | None = None
    agent_name: str | None = None
    stage_name: str | None = None
    attempt: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def fields(self, **overrides: Any) -> dict[str, Any]:
        combined: dict[str, Any] = {
            "workflow_id": self.workflow_id,
            "mapping_name": self.mapping_name,
            "agent": self.agent_name,
            "stage": self.stage_name,
            "attempt": self.attempt,
            **self.extra,
            **overrides,
        }
        return {key: val for key, val in combined.items() if val is not None}


class LogQuill:
    """Structured agent logger bridged to etl_cc's sanitized file logging."""

    def __init__(
        self,
        agent_name: str,
        stage_name: str | None = None,
        workflow_id: str | None = None,
        mapping_name: str | None = None,
        attempt: int | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        self._logger = get_agent_logger(agent_name)
        self._raw_logger = logging.getLogger(agent_name)
        self._ctx = LogQuillContext(
            workflow_id=workflow_id,
            mapping_name=mapping_name,
            agent_name=agent_name,
            stage_name=stage_name,
            attempt=attempt,
            extra=dict(extra or {}),
        )

    @property
    def raw_logger(self) -> logging.Logger:
        return self._raw_logger

    @staticmethod
    def _prepare_fields(event: str, fields: dict[str, Any]) -> dict[str, Any]:
        from etl_cc.logging_config import _compact_event_fields

        return _compact_event_fields(event, fields)

    def _emit(
        self,
        method: str,
        event: str,
        kind: str,
        fields: dict[str, Any],
        stage: str | None = None,
    ) -> None:
        prepared = self._prepare_fields(event, fields)
        prepared["_etl_log_kind"] = kind
        if stage is not None:
            prepared["_etl_stage"] = stage
        getattr(self._logger, method)(event, **prepared)

    def bind(self, **kwargs: Any) -> LogQuill:
        """Create a new LogQuill instance with updated or extra context fields."""
        next_extra = dict(self._ctx.extra)
        extra_updates = kwargs.get("extra")
        if isinstance(extra_updates, dict):
            next_extra.update(extra_updates)
        known = {
            "workflow_id",
            "mapping_name",
            "agent_name",
            "stage_name",
            "attempt",
            "extra",
        }
        for key, value in kwargs.items():
            if key not in known:
                next_extra[key] = value
        context = LogQuillContext(
            agent_name=kwargs.get("agent_name") or self._ctx.agent_name or "ETL_AGENT",
            stage_name=kwargs.get("stage_name", self._ctx.stage_name),
            workflow_id=kwargs.get("workflow_id", self._ctx.workflow_id),
            mapping_name=kwargs.get("mapping_name", self._ctx.mapping_name),
            attempt=kwargs.get("attempt", self._ctx.attempt),
            extra=next_extra,
        )
        if context.agent_name != self._ctx.agent_name:
            return LogQuill(
                agent_name=context.agent_name or "ETL_AGENT",
                stage_name=context.stage_name,
                workflow_id=context.workflow_id,
                mapping_name=context.mapping_name,
                attempt=context.attempt,
                extra=context.extra,
            )
        return self._from_context(self, context)

    def _stage_fields(self, **fields: Any) -> dict[str, Any]:
        merged = self._ctx.fields(**fields)
        merged.pop("stage", None)
        return merged

    @classmethod
    def _from_context(cls, source: LogQuill, context: LogQuillContext) -> LogQuill:
        bound = cls.__new__(cls)
        bound._logger = source._logger
        bound._raw_logger = source._raw_logger
        bound._ctx = context
        return bound

    def event(self, event_name: str, **fields: Any) -> None:
        upper = event_name.upper()
        method = (
            "error"
            if "FAILED" in upper or "ERROR" in upper
            else "warn"
            if any(word in upper for word in ("WARNING", "RETRY", "REVISE"))
            else "info"
        )
        self._emit(method, event_name, "event", self._ctx.fields(**fields))

    def exception(self, event_name: str, exc: Exception, **fields: Any) -> None:
        prepared = self._prepare_fields(event_name, self._ctx.fields(**fields))
        from etl_cc.logging_config import sanitize

        prepared.update(
            {
                "error_type": type(exc).__name__,
                "error": sanitize(str(exc)),
                "exc_info": exc,
                "_etl_log_kind": "exception",
            }
        )
        self._logger.error(event_name, **prepared)

    def banner(self, title: str, **fields: Any) -> None:
        self._emit("info", title, "banner", self._ctx.fields(**fields))

    def stage_start(self, stage: str | None = None, **fields: Any) -> None:
        stage_name = stage or self._ctx.stage_name or "UNKNOWN_STAGE"
        self._emit(
            "info",
            stage_name,
            "stage_start",
            self._stage_fields(**fields),
            stage=stage_name,
        )

    def stage_end(self, stage: str | None = None, **fields: Any) -> None:
        stage_name = stage or self._ctx.stage_name or "UNKNOWN_STAGE"
        self._emit(
            "info",
            stage_name,
            "stage_end",
            self._stage_fields(**fields),
            stage=stage_name,
        )

    def stage_warn(self, message: str, stage: str | None = None, **fields: Any) -> None:
        stage_name = stage or self._ctx.stage_name or "UNKNOWN_STAGE"
        stage_fields = self._stage_fields(**fields)
        stage_fields.pop("message", None)
        self._emit(
            "warn",
            message,
            "stage_warn",
            stage_fields,
            stage=stage_name,
        )

    def stage_err(self, error: Any, stage: str | None = None, **fields: Any) -> None:
        stage_name = stage or self._ctx.stage_name or "UNKNOWN_STAGE"
        stage_fields = self._stage_fields(**fields)
        stage_fields["error"] = error
        self._emit(
            "error",
            stage_name,
            "stage_err",
            stage_fields,
            stage=stage_name,
        )

    def metric(self, stage: str | None = None, **fields: Any) -> None:
        stage_name = stage or self._ctx.stage_name or "UNKNOWN_STAGE"
        self._emit(
            "info",
            stage_name,
            "metric",
            self._stage_fields(**fields),
            stage=stage_name,
        )
