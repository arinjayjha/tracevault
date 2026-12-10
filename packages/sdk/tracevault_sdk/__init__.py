"""TraceVault SDK.

import tracevault_sdk as tv

tv.configure(endpoint="http://localhost:8000", api_key="dev-key", agent_name="my-agent")

@tv.trace_agent
def handle(question): ...

@tv.trace_llm(provider="anthropic", model="claude-sonnet-5-5")
def ask(prompt): ...

@tv.trace_tool
def lookup_order(order_id): ...
"""

from tracevault_contracts import SpanStatus, SpanType
from tracevault_sdk._version import SDK_VERSION
from tracevault_sdk.client import TraceVaultClient, new_event_id, new_span_id, new_trace_id
from tracevault_sdk.context import wrap
from tracevault_sdk.exporter import BatchExporter, ExporterStats, InMemoryExporter, SpanExporter
from tracevault_sdk.redaction import redact_pii
from tracevault_sdk.tracing import (
    ActiveSpan,
    configure,
    current_span,
    flush,
    shutdown,
    span,
    trace_agent,
    trace_llm,
    trace_retrieval,
    trace_tool,
)
from tracevault_sdk.transport import HttpTransport, RetryPolicy, TransportError

__all__ = [
    "SDK_VERSION",
    "ActiveSpan",
    "BatchExporter",
    "ExporterStats",
    "HttpTransport",
    "InMemoryExporter",
    "RetryPolicy",
    "SpanExporter",
    "SpanStatus",
    "SpanType",
    "TraceVaultClient",
    "TransportError",
    "configure",
    "current_span",
    "flush",
    "new_event_id",
    "new_span_id",
    "new_trace_id",
    "redact_pii",
    "shutdown",
    "span",
    "trace_agent",
    "trace_llm",
    "trace_retrieval",
    "trace_tool",
    "wrap",
]
