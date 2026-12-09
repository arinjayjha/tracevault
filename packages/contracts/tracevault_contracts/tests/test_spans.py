from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from tracevault_contracts import SpanEvent, SpanType

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def make(**overrides):
    base = {
        "event_id": "0190a2b4-7c3d-7e5f-8a9b-0c1d2e3f4a5b",
        "trace_id": "a" * 32,
        "span_id": "b" * 16,
        "agent_name": "support-triage-agent",
        "span_type": "LLM_CALL",
        "span_name": "chat",
        "provider": "anthropic",
        "model_name": "claude-sonnet-5-5",
        "status": "OK",
        "start_time": T0.isoformat(),
        "end_time": (T0 + timedelta(milliseconds=850)).isoformat(),
        "sdk_version": "0.1.0",
    }
    base.update(overrides)
    return base


def test_valid_event_parses():
    ev = SpanEvent.model_validate(make())
    assert ev.span_type is SpanType.LLM_CALL
    assert ev.attempt == 1
    assert ev.schema_version == 1


@pytest.mark.parametrize(
    ("overrides", "fragment"),
    [
        ({"unknown_field": 1}, "Extra inputs"),
        ({"trace_id": "XYZ"}, "trace_id"),
        ({"event_id": "not-a-uuid"}, "event_id"),
        ({"end_time": (T0 - timedelta(seconds=1)).isoformat()}, "end_time"),
        ({"model_name": None}, "provider and model_name"),
        ({"span_type": "TOOL_CALL"}, "tool_name"),
        ({"start_time": "2026-01-01T00:00:00"}, "timezone"),
        ({"attempt": 0}, "attempt"),
        ({"input_tokens": -1}, "input_tokens"),
    ],
)
def test_invalid_events_rejected(overrides, fragment):
    with pytest.raises(ValidationError) as exc:
        SpanEvent.model_validate(make(**overrides))
    assert fragment.lower() in str(exc.value).lower()
