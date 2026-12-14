"""Decorators + context managers: span trees, context propagation, errors, payloads."""

from __future__ import annotations

import asyncio
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from tracevault_contracts import MAX_ERROR_MESSAGE_CHARS, MAX_PAYLOAD_CHARS, parse_span_event
from tracevault_sdk import (
    InMemoryExporter,
    SpanType,
    configure,
    current_span,
    span,
    trace_agent,
    trace_llm,
    trace_tool,
    wrap,
)


@pytest.fixture
def mem():
    exporter = InMemoryExporter()
    configure(exporter=exporter, agent_name="default-agent", environment="test")
    yield exporter
    configure(exporter=None)


def by_name(events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {e["span_name"]: e for e in events}


@trace_llm(provider="anthropic", model="claude-haiku-5-5")
def plan(question: str) -> str:
    current = current_span()
    assert current is not None
    current.set_usage(input_tokens=120, output_tokens=30)
    return "look up the order"


@trace_tool
def lookup_order(order_id: str) -> dict[str, Any]:
    return {"order_id": order_id, "status": "shipped"}


@trace_agent(agent_name="support-triage-agent")
def handle_ticket(question: str) -> dict[str, Any]:
    plan(question)
    return lookup_order("A-17")


def test_nested_decorators_build_one_trace_with_children_emitted_first(mem):
    result = handle_ticket("Where is my order?")

    assert result == {"order_id": "A-17", "status": "shipped"}
    assert [e["span_name"] for e in mem.events] == ["plan", "lookup_order", "handle_ticket"]
    spans = by_name(mem.events)
    root = spans["handle_ticket"]
    assert root["parent_span_id"] is None
    assert root["span_type"] == "AGENT_STEP"
    for child in ("plan", "lookup_order"):
        assert spans[child]["parent_span_id"] == root["span_id"]
        assert spans[child]["trace_id"] == root["trace_id"]
    assert {e["agent_name"] for e in mem.events} == {"support-triage-agent"}
    assert {e["environment"] for e in mem.events} == {"test"}

    llm = spans["plan"]
    assert (llm["span_type"], llm["provider"], llm["model_name"]) == (
        "LLM_CALL",
        "anthropic",
        "claude-haiku-5-5",
    )
    assert (llm["input_tokens"], llm["output_tokens"]) == (120, 30)
    assert spans["lookup_order"]["tool_name"] == "lookup_order"
    for e in mem.events:
        parse_span_event(e)  # everything emitted passes the gateway contract


def test_each_top_level_call_starts_a_new_trace(mem):
    handle_ticket("a")
    handle_ticket("b")
    roots = [e for e in mem.events if e["parent_span_id"] is None]
    assert len(roots) == 2
    assert roots[0]["trace_id"] != roots[1]["trace_id"]


def test_spans_without_an_agent_use_the_configured_default_agent(mem):
    lookup_order("A-1")
    assert mem.events[0]["agent_name"] == "default-agent"


def test_async_children_running_concurrently_share_the_same_parent(mem):
    @trace_tool(name="search")
    async def search(q: str) -> str:
        await asyncio.sleep(0.01)
        return q

    @trace_agent(agent_name="research-agent")
    async def research() -> list[str]:
        return list(await asyncio.gather(search("a"), search("b")))

    assert asyncio.run(research()) == ["a", "b"]

    root = next(e for e in mem.events if e["parent_span_id"] is None)
    children = [e for e in mem.events if e["parent_span_id"] == root["span_id"]]
    assert len(children) == 2
    assert len({c["span_id"] for c in children}) == 2
    assert all(c["trace_id"] == root["trace_id"] for c in children)


def test_exception_marks_span_error_and_is_reraised_unchanged(mem):
    boom = ValueError("bad input")

    @trace_tool
    def fails() -> None:
        raise boom

    with pytest.raises(ValueError) as exc:
        fails()

    assert exc.value is boom
    event = mem.events[0]
    assert (event["status"], event["error_type"], event["error_message"]) == (
        "ERROR",
        "ValueError",
        "bad input",
    )


def test_timeout_errors_get_timeout_status(mem):
    @trace_tool
    def slow() -> None:
        raise TimeoutError("took too long")

    with pytest.raises(TimeoutError):
        slow()
    assert mem.events[0]["status"] == "TIMEOUT"


def test_long_error_messages_are_truncated(mem):
    @trace_tool
    def fails() -> None:
        raise RuntimeError("x" * 5000)

    with pytest.raises(RuntimeError):
        fails()
    assert len(mem.events[0]["error_message"]) == MAX_ERROR_MESSAGE_CHARS


def test_thread_pool_loses_context_unless_wrapped(mem):
    @trace_agent
    def fan_out() -> None:
        with ThreadPoolExecutor(max_workers=2) as pool:
            pool.submit(lookup_order, "plain").result()
            pool.submit(wrap(lookup_order), "wrapped").result()

    fan_out()

    root = next(e for e in mem.events if e["span_name"] == "fan_out")
    tools = [e for e in mem.events if e["span_name"] == "lookup_order"]
    plain = next(t for t in tools if "plain" in t["input_payload"])
    wrapped = next(t for t in tools if "wrapped" in t["input_payload"])
    assert plain["trace_id"] != root["trace_id"]  # contextvars don't cross into threads
    assert wrapped["trace_id"] == root["trace_id"]
    assert wrapped["parent_span_id"] == root["span_id"]


def test_wrapped_function_can_run_concurrently_in_many_threads(mem):
    @trace_agent
    def fan_out() -> None:
        task = wrap(lookup_order)
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(task, [str(i) for i in range(32)]))

    fan_out()
    assert len(mem.events) == 33


def test_span_context_manager_sync_and_async(mem):
    with span("retrieve_docs", SpanType.RETRIEVAL) as s:
        s.set_attribute("k", 3)
        s.set_output({"docs": 2})

    async def go() -> None:
        async with span("think", SpanType.AGENT_STEP):
            await asyncio.sleep(0)

    asyncio.run(go())

    spans = by_name(mem.events)
    assert spans["retrieve_docs"]["span_type"] == "RETRIEVAL"
    assert spans["retrieve_docs"]["attributes"] == {"k": "3"}
    assert json.loads(spans["retrieve_docs"]["output_payload"]) == {"docs": 2}
    assert spans["think"]["span_type"] == "AGENT_STEP"


def test_payloads_capture_arguments_and_result_but_not_self(mem):
    class Bot:
        @trace_tool
        def act(self, city: str, days: int = 3) -> list[str]:
            return [city] * days

    Bot().act("Pune", days=2)

    event = mem.events[0]
    assert json.loads(event["input_payload"]) == {"city": "Pune", "days": 2}
    assert json.loads(event["output_payload"]) == ["Pune", "Pune"]
    assert event["payload_truncated"] is False


def test_large_payloads_are_truncated_and_flagged(mem):
    @trace_tool
    def echo(text: str) -> str:
        return text

    echo("y" * 20_000)

    event = mem.events[0]
    assert len(event["input_payload"]) == MAX_PAYLOAD_CHARS
    assert len(event["output_payload"]) == MAX_PAYLOAD_CHARS
    assert event["payload_truncated"] is True


def test_payload_capture_can_be_disabled():
    exporter = InMemoryExporter()
    configure(exporter=exporter, capture_payloads=False)
    try:
        lookup_order("A-1")
    finally:
        configure(exporter=None)
    assert exporter.events[0]["input_payload"] is None
    assert exporter.events[0]["output_payload"] is None


def test_redaction_hook_runs_before_payloads_leave_the_process():
    exporter = InMemoryExporter()
    configure(exporter=exporter, redact=lambda text: text.replace("ana@example.com", "[EMAIL]"))
    try:
        lookup_order("ana@example.com")
    finally:
        configure(exporter=None)
    assert "ana@example.com" not in exporter.events[0]["input_payload"]
    assert "[EMAIL]" in exporter.events[0]["input_payload"]


def test_failing_redaction_hook_drops_the_payload_but_not_the_call():
    def broken(text: str) -> str:
        raise RuntimeError("redactor bug")

    exporter = InMemoryExporter()
    configure(exporter=exporter, redact=broken)
    try:
        assert lookup_order("A-1")["status"] == "shipped"
    finally:
        configure(exporter=None)
    assert exporter.events[0]["input_payload"] is None


def test_llm_usage_is_read_from_sdk_style_responses(mem):
    @trace_llm(provider="anthropic", model="claude-sonnet-5-5")
    def call() -> Any:
        return SimpleNamespace(usage=SimpleNamespace(input_tokens=900, output_tokens=75))

    call()
    assert (mem.events[0]["input_tokens"], mem.events[0]["output_tokens"]) == (900, 75)
    assert mem.events[0]["schema_version"] == 1  # no breakdown -> stays v1


def test_anthropic_cache_usage_becomes_a_v2_event_with_total_input(mem):
    """Anthropic's input_tokens excludes cache reads/writes; the contract's input_tokens is the
    total and cached_input_tokens a subset of it."""

    @trace_llm(provider="anthropic", model="claude-sonnet-5-5")
    def call() -> Any:
        usage = SimpleNamespace(
            input_tokens=100,
            cache_read_input_tokens=800,
            cache_creation_input_tokens=50,
            output_tokens=75,
        )
        return SimpleNamespace(usage=usage)

    call()
    ev = mem.events[0]
    assert ev["schema_version"] == 2
    assert (ev["input_tokens"], ev["cached_input_tokens"]) == (950, 800)
    assert (ev["output_tokens"], ev["reasoning_tokens"]) == (75, None)


def test_openai_style_usage_details_become_a_v2_event(mem):
    @trace_llm(provider="openai", model="some-model")
    def call() -> Any:
        return {
            "usage": {
                "prompt_tokens": 1000,
                "completion_tokens": 300,
                "prompt_tokens_details": {"cached_tokens": 400},
                "completion_tokens_details": {"reasoning_tokens": 120},
            }
        }

    call()
    ev = mem.events[0]
    assert ev["schema_version"] == 2
    assert (ev["input_tokens"], ev["cached_input_tokens"]) == (1000, 400)
    assert (ev["output_tokens"], ev["reasoning_tokens"]) == (300, 120)


def test_set_usage_accepts_the_breakdown(mem):
    with span("chat", SpanType.LLM_CALL, provider="anthropic", model_name="claude-opus-5-5") as s:
        s.set_usage(
            input_tokens=500, output_tokens=200, cached_input_tokens=300, reasoning_tokens=50
        )
    ev = mem.events[0]
    assert ev["schema_version"] == 2
    assert (ev["cached_input_tokens"], ev["reasoning_tokens"]) == (300, 50)


def test_telemetry_failures_never_break_the_host_function():
    class ExplodingExporter(InMemoryExporter):
        def export(self, event: Any) -> None:
            raise RuntimeError("exporter bug")

    configure(exporter=ExplodingExporter())
    try:
        assert lookup_order("A-1")["status"] == "shipped"
    finally:
        configure(exporter=None)


def test_unconfigured_sdk_is_a_noop():
    configure(exporter=None)
    assert lookup_order("A-1")["status"] == "shipped"


def test_overlong_names_are_truncated_to_a_valid_span(mem):
    with span("n" * 500, SpanType.AGENT_STEP):
        pass
    parse_span_event(mem.events[0])
    assert len(mem.events[0]["span_name"]) == 128


def test_generator_functions_are_rejected_at_decoration_time():
    with pytest.raises(TypeError):

        @trace_tool
        def gen() -> Any:
            yield 1


def test_duration_reflects_elapsed_time(mem):
    @trace_tool
    def wait() -> None:
        time.sleep(0.02)

    wait()
    event = mem.events[0]
    start = datetime.fromisoformat(event["start_time"])
    end = datetime.fromisoformat(event["end_time"])
    assert (end - start).total_seconds() >= 0.02


def test_session_id_and_nested_agents_stay_in_one_trace(mem):
    @trace_agent(name="sub_step")
    def sub() -> None:
        lookup_order("A-1")

    @trace_agent(agent_name="support-triage-agent", session_id="sess-1")
    def outer() -> None:
        sub()

    outer()
    assert len({e["trace_id"] for e in mem.events}) == 1
    assert {e["session_id"] for e in mem.events} == {"sess-1"}
    assert by_name(mem.events)["sub_step"]["span_type"] == "AGENT_STEP"
