from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from tracevault_contracts import SpanEventV1, SpanEventV2, SpanType, parse_span_event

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
    ev = parse_span_event(make())
    assert isinstance(ev, SpanEventV1)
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
        parse_span_event(make(**overrides))
    assert fragment.lower() in str(exc.value).lower()


# ------------------------------------------------------------------ schema_version 2


def test_v2_event_carries_cached_and_reasoning_tokens():
    ev = parse_span_event(
        make(
            schema_version=2,
            input_tokens=1000,
            output_tokens=300,
            cached_input_tokens=600,
            reasoning_tokens=120,
        )
    )
    assert isinstance(ev, SpanEventV2)
    assert (ev.cached_input_tokens, ev.reasoning_tokens) == (600, 120)
    assert ev.model_dump(mode="json")["schema_version"] == 2


def test_v2_fields_are_optional():
    ev = parse_span_event(make(schema_version=2, input_tokens=10, output_tokens=5))
    assert isinstance(ev, SpanEventV2)
    assert ev.cached_input_tokens is None and ev.reasoning_tokens is None


@pytest.mark.parametrize(
    ("overrides", "fragment"),
    [
        # v2 fields on a v1 event are unknown fields: contract drift goes to the DLQ
        ({"cached_input_tokens": 5}, "Extra inputs"),
        (
            {"schema_version": 2, "input_tokens": 10, "cached_input_tokens": 11},
            "cached_input_tokens must be <= input_tokens",
        ),
        (
            {"schema_version": 2, "output_tokens": 10, "reasoning_tokens": 11},
            "reasoning_tokens must be <= output_tokens",
        ),
        ({"schema_version": 2, "cached_input_tokens": -1}, "cached_input_tokens"),
        ({"schema_version": 3}, "schema_version"),
        ({"schema_version": "2"}, "schema_version"),
    ],
)
def test_invalid_versioned_events_rejected(overrides, fragment):
    with pytest.raises(ValidationError) as exc:
        parse_span_event(make(**overrides))
    assert fragment.lower() in str(exc.value).lower()


def test_error_locations_have_no_union_prefix():
    """The DLQ groups rejections by location: `input_tokens`, never `2.input_tokens`."""
    with pytest.raises(ValidationError) as exc:
        parse_span_event(make(schema_version=2, input_tokens="lots"))
    assert exc.value.errors()[0]["loc"] == ("input_tokens",)
