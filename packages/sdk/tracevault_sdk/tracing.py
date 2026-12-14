"""@trace_agent / @trace_llm / @trace_tool / @trace_retrieval and the `span()` context manager.

One span = one event, emitted when the span ends (so children are emitted before parents).
Telemetry must never change the host function's behavior: every tracing step is guarded, the
host function's exceptions are recorded and re-raised unchanged, and if anything inside the
SDK fails the span is simply not emitted.

Timing: the wall clock is read once at span start; `end_time = start_time + perf_counter
duration`, so a wall-clock jump (NTP) can't distort a span's duration.
"""

from __future__ import annotations

import contextlib
import functools
import inspect
import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Any, ParamSpec, Protocol, TypeVar, cast, overload

from tracevault_contracts import (
    MAX_ERROR_MESSAGE_CHARS,
    MAX_PAYLOAD_CHARS,
    SpanEvent,
    SpanEventV1,
    SpanEventV2,
    SpanStatus,
    SpanType,
)
from tracevault_sdk._version import SDK_VERSION
from tracevault_sdk.client import new_event_id, new_span_id, new_trace_id
from tracevault_sdk.context import CURRENT_SPAN
from tracevault_sdk.exporter import BatchExporter, SpanExporter
from tracevault_sdk.transport import HttpTransport

P = ParamSpec("P")
R = TypeVar("R")

MAX_NAME_CHARS = 128
_TIMEOUT_ERRORS: tuple[type[BaseException], ...] = (TimeoutError,)


# ---------------------------------------------------------------------------- configuration


@dataclass(frozen=True)
class _Config:
    exporter: SpanExporter | None = None
    owns_exporter: bool = False
    agent_name: str = "unknown-agent"
    environment: str = "dev"
    capture_payloads: bool = True
    redact: Callable[[str], str] | None = None


_config = _Config()
_config_lock = threading.Lock()
_dropped_spans = 0  # spans the SDK failed to build (never visible to the host app)


def configure(
    *,
    endpoint: str | None = None,
    api_key: str | None = None,
    exporter: SpanExporter | None = None,
    agent_name: str = "unknown-agent",
    environment: str = "dev",
    capture_payloads: bool = True,
    redact: Callable[[str], str] | None = None,
    **exporter_options: Any,
) -> None:
    """Set up the SDK. Give `endpoint` + `api_key` to send to a gateway with a background
    BatchExporter (extra keyword arguments go to it), or pass your own `exporter`.
    With neither, tracing is a no-op. Calling configure again replaces (and shuts down) an
    exporter that configure created."""
    global _config
    owns = False
    if exporter is None and endpoint:
        exporter = BatchExporter(HttpTransport(endpoint, api_key or ""), **exporter_options)
        owns = True
    new = _Config(exporter, owns, agent_name, environment, capture_payloads, redact)
    with _config_lock:
        old, _config = _config, new
    if old.owns_exporter and old.exporter is not None and old.exporter is not exporter:
        old.exporter.shutdown()


def flush(timeout: float | None = 5.0) -> bool:
    exporter = _config.exporter
    return exporter.flush(timeout) if exporter is not None else True


def shutdown(timeout: float = 5.0) -> bool:
    exporter = _config.exporter
    return exporter.shutdown(timeout) if exporter is not None else True


# ---------------------------------------------------------------------------- payload helpers


def _clip(text: str, limit: int) -> str:
    return text[:limit] if len(text) > limit else text


def _name(value: str | None, fallback: str) -> str:
    return _clip(value or fallback, MAX_NAME_CHARS) or fallback


def _to_json(value: Any) -> str:
    return json.dumps(value, default=str, ensure_ascii=False)


@dataclass(frozen=True)
class Usage:
    input_tokens: int | None = None  # total, including cached tokens
    output_tokens: int | None = None  # total, including reasoning tokens
    cached_input_tokens: int | None = None
    reasoning_tokens: int | None = None


def _get(obj: Any, name: str) -> Any:
    return obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)


def _int(obj: Any, *names: str) -> int | None:
    for n in names:
        v = _get(obj, n) if obj is not None else None
        if isinstance(v, int) and not isinstance(v, bool):
            return v
    return None


def _extract_usage(result: Any) -> Usage:
    """Token usage from Anthropic-style or OpenAI-style responses, as objects or dicts.

    Anthropic: `input_tokens` excludes prompt-cache reads and writes, so the total is
    input + cache_read + cache_creation, and cache reads are the cached subset.
    OpenAI-style: `prompt_tokens` already includes `prompt_tokens_details.cached_tokens`;
    `completion_tokens_details.reasoning_tokens` is a subset of `completion_tokens`.
    """
    usage = _get(result, "usage") if result is not None else None
    if usage is None:
        return Usage()
    cache_read = _int(usage, "cache_read_input_tokens")
    cache_write = _int(usage, "cache_creation_input_tokens")
    if cache_read is not None or cache_write is not None:
        base = _int(usage, "input_tokens") or 0
        return Usage(
            input_tokens=base + (cache_read or 0) + (cache_write or 0),
            output_tokens=_int(usage, "output_tokens"),
            cached_input_tokens=cache_read or 0,
        )
    return Usage(
        input_tokens=_int(usage, "input_tokens", "prompt_tokens"),
        output_tokens=_int(usage, "output_tokens", "completion_tokens"),
        cached_input_tokens=_int(_get(usage, "prompt_tokens_details"), "cached_tokens"),
        reasoning_tokens=_int(_get(usage, "completion_tokens_details"), "reasoning_tokens"),
    )


# ---------------------------------------------------------------------------- spans


class ActiveSpan:
    """Handle to an open span: `current_span()` returns it, `span()` yields it."""

    def __init__(
        self,
        name: str,
        span_type: SpanType,
        *,
        parent: ActiveSpan | None,
        config: _Config,
        agent_name: str | None = None,
        session_id: str | None = None,
        provider: str | None = None,
        model_name: str | None = None,
        tool_name: str | None = None,
        attempt: int = 1,
    ) -> None:
        self._config = config
        self.trace_id: str = parent.trace_id if parent else new_trace_id()
        self.span_id = new_span_id()
        self.parent_span_id = parent.span_id if parent else None
        self.agent_name: str = _name(
            agent_name or (parent.agent_name if parent else None), config.agent_name
        )
        self.session_id: str | None = session_id or (parent.session_id if parent else None)
        self.span_type = span_type
        self.span_name = _name(name, "span")
        self.provider = provider
        self.model_name = model_name
        self.tool_name = _name(tool_name, "tool") if tool_name else None
        self.attempt = attempt
        self.status = SpanStatus.OK
        self.error_type: str | None = None
        self.error_message: str | None = None
        self.input_tokens: int | None = None
        self.output_tokens: int | None = None
        self.cached_input_tokens: int | None = None  # set -> the span is sent as schema v2
        self.reasoning_tokens: int | None = None
        self.input_payload: str | None = None
        self.output_payload: str | None = None
        self.payload_truncated = False
        self.attributes: dict[str, str] = {}
        self._start_wall = datetime.now(UTC)
        self._start_perf = time.perf_counter()

    # -- public setters (all safe to call from host code; they never raise)

    def set_usage(
        self,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        cached_input_tokens: int | None = None,
        reasoning_tokens: int | None = None,
    ) -> None:
        """Totals plus optional subsets (cached of input, reasoning of output)."""
        if input_tokens is not None:
            self.input_tokens = input_tokens
        if output_tokens is not None:
            self.output_tokens = output_tokens
        if cached_input_tokens is not None:
            self.cached_input_tokens = cached_input_tokens
        if reasoning_tokens is not None:
            self.reasoning_tokens = reasoning_tokens

    def set_model(self, provider: str, model_name: str) -> None:
        self.provider, self.model_name = provider, model_name

    def set_attribute(self, key: str, value: Any) -> None:
        with contextlib.suppress(Exception):
            self.attributes[str(key)] = str(value)

    def set_input(self, value: Any) -> None:
        self.input_payload = self._payload(value)

    def set_output(self, value: Any) -> None:
        self.output_payload = self._payload(value)

    # -- internals

    def _payload(self, value: Any) -> str | None:
        if not self._config.capture_payloads:
            return None
        try:
            text = value if isinstance(value, str) else _to_json(value)
            if self._config.redact is not None:
                text = self._config.redact(text)
        except Exception:
            return None  # unserializable value or a broken redactor: send no payload
        if len(text) > MAX_PAYLOAD_CHARS:
            self.payload_truncated = True
            text = text[:MAX_PAYLOAD_CHARS]
        return text

    def _record_error(self, exc: BaseException) -> None:
        self.status = SpanStatus.TIMEOUT if isinstance(exc, _TIMEOUT_ERRORS) else SpanStatus.ERROR
        self.error_type = _name(type(exc).__name__, "Exception")
        self.error_message = _clip(str(exc), MAX_ERROR_MESSAGE_CHARS) or None

    def _to_event(self) -> SpanEvent:
        elapsed = time.perf_counter() - self._start_perf
        fields: dict[str, Any] = {}
        model: type[SpanEventV1] = SpanEventV1
        if self.cached_input_tokens is not None or self.reasoning_tokens is not None:
            model = SpanEventV2
            fields = {
                "cached_input_tokens": self.cached_input_tokens,
                "reasoning_tokens": self.reasoning_tokens,
            }
        return model(
            **fields,
            event_id=new_event_id(),
            trace_id=self.trace_id,
            span_id=self.span_id,
            parent_span_id=self.parent_span_id,
            session_id=self.session_id,
            agent_name=self.agent_name,
            span_type=self.span_type,
            span_name=self.span_name,
            provider=self.provider,
            model_name=self.model_name,
            tool_name=self.tool_name,
            status=self.status,
            attempt=self.attempt,
            error_type=self.error_type,
            error_message=self.error_message,
            input_tokens=self.input_tokens,
            output_tokens=self.output_tokens,
            start_time=self._start_wall,
            end_time=self._start_wall + timedelta(seconds=elapsed),
            input_payload=self.input_payload,
            output_payload=self.output_payload,
            payload_truncated=self.payload_truncated,
            attributes=self.attributes,
            environment=self._config.environment,
            sdk_version=SDK_VERSION,
        )


class _NoopSpan(ActiveSpan):
    """Returned when tracing is off or a span couldn't be created; never emitted."""

    def __init__(self) -> None:
        super().__init__("noop", SpanType.AGENT_STEP, parent=None, config=_Config())


class SpanScope:
    """Opens a span on enter and emits it on exit. Usable with `with` and `async with`."""

    def __init__(self, name: str, span_type: SpanType, **options: Any) -> None:
        self._name = name
        self._type = span_type
        self._options = options
        self._span: ActiveSpan = _NOOP
        self._token: Any = None

    def __enter__(self) -> ActiveSpan:
        try:
            config = _config
            if config.exporter is None:
                return _NOOP
            self._span = ActiveSpan(
                self._name, self._type, parent=CURRENT_SPAN.get(), config=config, **self._options
            )
            self._token = CURRENT_SPAN.set(self._span)
        except Exception:
            self._span = _NOOP
        return self._span

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        active = self._span
        if active is _NOOP:
            return
        try:
            if self._token is not None:
                CURRENT_SPAN.reset(self._token)
        except Exception:
            pass
        try:
            if exc is not None:
                active._record_error(exc)
            exporter = active._config.exporter
            if exporter is not None:
                exporter.export(active._to_event())
        except Exception:
            global _dropped_spans
            _dropped_spans += 1

    async def __aenter__(self) -> ActiveSpan:
        return self.__enter__()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.__exit__(exc_type, exc, tb)


_NOOP: ActiveSpan = _NoopSpan()


def current_span() -> ActiveSpan:
    """The innermost open span in this context. When there is none (or tracing is off) this is
    a no-op span, so `current_span().set_usage(...)` is always safe to call."""
    return CURRENT_SPAN.get() or _NOOP


def span(
    name: str,
    span_type: SpanType = SpanType.AGENT_STEP,
    *,
    agent_name: str | None = None,
    session_id: str | None = None,
    provider: str | None = None,
    model_name: str | None = None,
    tool_name: str | None = None,
    attempt: int = 1,
) -> SpanScope:
    """`with span("retrieve_docs", SpanType.RETRIEVAL) as s: ...` (or `async with`)."""
    return SpanScope(
        name,
        span_type,
        agent_name=agent_name,
        session_id=session_id,
        provider=provider,
        model_name=model_name,
        tool_name=tool_name,
        attempt=attempt,
    )


# ---------------------------------------------------------------------------- decorators


class SpanDecorator(Protocol):
    def __call__(self, fn: Callable[P, R], /) -> Callable[P, R]: ...


def _bound_arguments(sig: inspect.Signature | None, args: Any, kwargs: Any) -> Any:
    if sig is None:
        return {"args": args, "kwargs": kwargs}
    bound = sig.bind_partial(*args, **kwargs)
    bound.apply_defaults()
    params = list(sig.parameters)
    skip = params[0] if params and params[0] in ("self", "cls") else None
    return {k: v for k, v in bound.arguments.items() if k != skip}


def _instrument[**P, R](
    fn: Callable[P, R],
    span_type: SpanType,
    name: str | None,
    *,
    tool_from_name: bool = False,
    **options: Any,
) -> Callable[P, R]:
    if inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError(
            f"cannot trace generator function {fn.__qualname__}: wrap the consuming code in "
            "`with tracevault_sdk.span(...)` instead"
        )
    span_name = name or fn.__name__
    if tool_from_name:
        options["tool_name"] = span_name
    try:
        sig: inspect.Signature | None = inspect.signature(fn)
    except (TypeError, ValueError):
        sig = None

    def before(active: ActiveSpan, args: Any, kwargs: Any) -> None:
        if active is _NOOP or not active._config.capture_payloads:
            return
        with contextlib.suppress(Exception):
            active.set_input(_bound_arguments(sig, args, kwargs))

    def after(active: ActiveSpan, result: Any) -> None:
        if active is _NOOP:
            return
        try:
            if span_type is SpanType.LLM_CALL and active.input_tokens is None:
                u = _extract_usage(result)
                active.set_usage(
                    u.input_tokens, u.output_tokens, u.cached_input_tokens, u.reasoning_tokens
                )
            if active._config.capture_payloads:
                active.set_output(result)
        except Exception:
            pass

    if inspect.iscoroutinefunction(fn):

        @functools.wraps(fn)
        async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
            with SpanScope(span_name, span_type, **options) as active:
                before(active, args, kwargs)
                result = await fn(*args, **kwargs)
                after(active, result)
                return result

        return cast(Callable[P, R], async_wrapper)

    @functools.wraps(fn)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        with SpanScope(span_name, span_type, **options) as active:
            before(active, args, kwargs)
            result = fn(*args, **kwargs)
            after(active, result)
            return result

    return wrapper


@overload
def trace_agent[**P, R](fn: Callable[P, R], /) -> Callable[P, R]: ...
@overload
def trace_agent(
    fn: None = None,
    /,
    *,
    name: str | None = None,
    agent_name: str | None = None,
    session_id: str | None = None,
) -> SpanDecorator: ...
def trace_agent(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    name: str | None = None,
    agent_name: str | None = None,
    session_id: str | None = None,
) -> Any:
    """An agent step (AGENT_STEP). The outermost one is the trace root; `agent_name` and
    `session_id` apply to every span below it."""

    def deco(f: Callable[P, R]) -> Callable[P, R]:
        return _instrument(
            f, SpanType.AGENT_STEP, name, agent_name=agent_name, session_id=session_id
        )

    return deco(fn) if fn is not None else deco


def trace_llm(*, provider: str, model: str, name: str | None = None) -> SpanDecorator:
    """An LLM call (LLM_CALL). Token usage is read from the return value when it looks like an
    Anthropic/OpenAI response; otherwise call `current_span().set_usage(...)`."""

    def deco(f: Callable[P, R]) -> Callable[P, R]:
        return _instrument(f, SpanType.LLM_CALL, name, provider=provider, model_name=model)

    return deco


@overload
def trace_tool[**P, R](fn: Callable[P, R], /) -> Callable[P, R]: ...
@overload
def trace_tool(fn: None = None, /, *, name: str | None = None) -> SpanDecorator: ...
def trace_tool(fn: Callable[..., Any] | None = None, /, *, name: str | None = None) -> Any:
    """A tool call (TOOL_CALL); `tool_name` is `name` or the function name."""

    def deco(f: Callable[P, R]) -> Callable[P, R]:
        return _instrument(f, SpanType.TOOL_CALL, name, tool_from_name=True)

    return deco(fn) if fn is not None else deco


@overload
def trace_retrieval[**P, R](fn: Callable[P, R], /) -> Callable[P, R]: ...
@overload
def trace_retrieval(fn: None = None, /, *, name: str | None = None) -> SpanDecorator: ...
def trace_retrieval(fn: Callable[..., Any] | None = None, /, *, name: str | None = None) -> Any:
    """A retrieval step (RETRIEVAL), e.g. a vector search."""

    def deco(f: Callable[P, R]) -> Callable[P, R]:
        return _instrument(f, SpanType.RETRIEVAL, name)

    return deco(fn) if fn is not None else deco
