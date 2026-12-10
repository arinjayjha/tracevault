"""SDK decorators -> background exporter -> real HTTP gateway -> durable landing files."""

from __future__ import annotations

import tracevault_sdk as tv
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz


def test_decorated_agent_lands_through_the_background_exporter(live_gateway):
    @tv.trace_llm(provider="anthropic", model="claude-haiku-5-5")
    def classify(text: str) -> dict[str, object]:
        return {"intent": "order_status", "usage": {"input_tokens": 50, "output_tokens": 4}}

    @tv.trace_tool
    def lookup_order(order_id: str) -> str:
        return "shipped"

    @tv.trace_agent(agent_name="e2e-agent")
    def handle(text: str) -> str:
        classify(text)
        return lookup_order("A-17")

    tv.configure(
        endpoint=live_gateway.url,
        api_key=live_gateway.api_key,
        environment="test",
        flush_interval=0.05,
    )
    try:
        for _ in range(5):
            handle("where is my order?")
        assert tv.flush(timeout=10)
    finally:
        tv.configure(exporter=None)

    fs, root = filesystem(live_gateway.settings.landing_root)
    landed = [r for p in list_complete_files(fs, f"{root}/pending") for r in read_jsonl_gz(fs, p)]
    assert len(landed) == 15
    assert len({r["trace_id"] for r in landed}) == 5
    assert {r["agent_name"] for r in landed} == {"e2e-agent"}
    llm = [r for r in landed if r["span_type"] == "LLM_CALL"]
    assert {(r["input_tokens"], r["output_tokens"]) for r in llm} == {(50, 4)}
