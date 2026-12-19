import io
import logging

from logquill import Level

from etl_cc import logging_config
from etl_cc.logquill import LogQuill, _resolve_level


def test_resolve_level_maps_warning_and_falls_back_to_info():
    assert _resolve_level("WARNING") is Level.WARN
    assert _resolve_level("not-a-level") is Level.INFO


def test_stage_helpers_bridge_sanitized_compact_fields(monkeypatch):
    output = io.StringIO()
    logger = logging.Logger("test-logquill", level=logging.DEBUG)
    logger.addHandler(logging.StreamHandler(output))
    logger.propagate = False
    monkeypatch.setattr(logging_config, "configure_logging", lambda _name: logger)
    monkeypatch.setenv("ETL_CC_LOG_LEVEL", "DEBUG")

    qlog = LogQuill(
        agent_name="TEST_AGENT",
        stage_name="ACTUAL_STAGE",
        extra={"stage": "EXTRA_STAGE"},
    )
    qlog.stage_start()
    qlog.stage_end()
    qlog.stage_warn("manual review needed")
    qlog.stage_err("validation failed")
    qlog.metric(
        response_payload={
            "status": "ok",
            "rows": [1, 2],
            "api_key": "must-not-be-logged",
        }
    )
    qlog.bind(mapping_name="orders").event("AGENT_COMPLETED")
    try:
        raise ValueError("safe test failure")
    except ValueError as exc:
        qlog.exception("AGENT_FAILED", exc)

    text = output.getvalue()
    assert "[START] ACTUAL_STAGE" in text
    assert "[DONE]  ACTUAL_STAGE" in text
    assert "[WARN]  ACTUAL_STAGE" in text
    assert "[FAIL]  ACTUAL_STAGE" in text
    stage_lines = [
        line
        for line in text.splitlines()
        if any(marker in line for marker in ("[START]", "[DONE]", "[WARN]", "[FAIL]"))
    ]
    assert all("EXTRA_STAGE" not in line for line in stage_lines)
    assert "row_count=2" in text
    assert "mapping_name=orders" in text
    assert "ValueError" in text
    assert "must-not-be-logged" not in text
