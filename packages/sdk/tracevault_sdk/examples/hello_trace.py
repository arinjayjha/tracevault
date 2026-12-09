"""Walking-skeleton producer: emits one 3-span agent trace (root -> LLM call -> tool call).

uv run python -m tracevault_sdk.examples.hello_trace --endpoint http://localhost:8000
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta

from tracevault_contracts import SpanEvent
from tracevault_sdk import SDK_VERSION, TraceVaultClient, new_event_id, new_span_id, new_trace_id


def build_trace(now: datetime | None = None) -> list[SpanEvent]:
    t0 = now or datetime.now(UTC)
    trace_id, root, llm, tool = new_trace_id(), new_span_id(), new_span_id(), new_span_id()
    common = {
        "trace_id": trace_id,
        "agent_name": "support-triage-agent",
        "sdk_version": SDK_VERSION,
    }
    return [
        SpanEvent(
            event_id=new_event_id(),
            span_id=llm,
            parent_span_id=root,
            span_type="LLM_CALL",
            span_name="chat",
            provider="anthropic",
            model_name="claude-sonnet-5-5",
            status="OK",
            input_tokens=812,
            output_tokens=164,
            start_time=t0 + timedelta(milliseconds=20),
            end_time=t0 + timedelta(milliseconds=940),
            input_payload='{"messages":[{"role":"user","content":"Where is my order?"}]}',
            output_payload='{"tool_call":"lookup_order"}',
            **common,
        ),
        SpanEvent(
            event_id=new_event_id(),
            span_id=tool,
            parent_span_id=root,
            span_type="TOOL_CALL",
            span_name="lookup_order",
            tool_name="lookup_order",
            status="OK",
            start_time=t0 + timedelta(milliseconds=950),
            end_time=t0 + timedelta(milliseconds=1210),
            **common,
        ),
        SpanEvent(
            event_id=new_event_id(),
            span_id=root,
            span_type="AGENT_STEP",
            span_name="handle_ticket",
            status="OK",
            start_time=t0,
            end_time=t0 + timedelta(milliseconds=1250),
            **common,
        ),
    ]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="http://localhost:8000")
    parser.add_argument("--api-key", default="dev-key")
    args = parser.parse_args()
    with TraceVaultClient(args.endpoint, args.api_key) as client:
        print(client.send(build_trace()))


if __name__ == "__main__":
    main()
