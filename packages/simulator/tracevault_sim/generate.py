"""Seeded, per-day generation of agent traces plus delivery chaos, with ground-truth labels.

No decorators and no sleeping: spans are built directly with synthetic, back-dated timestamps
(integer microseconds, so there is no float drift). `generate_day(d)` is a pure function of
(seed, date, traces_per_day): the same inputs give byte-identical request bodies.

Two layers:
1. Generation: realistic span trees per agent persona, with retries (sibling spans with a higher
   `attempt`), errors and timeouts, incidents, runaway loops, PII in prompts, long payloads.
2. Delivery: emission order (by end_time), batching, duplicate re-sends, invalid events and
   garbage bodies. `labels` records exactly what was injected, so the pipeline's output can be
   reconciled against ground truth.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
import string
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from tracevault_contracts import MAX_PAYLOAD_CHARS
from tracevault_sdk import SDK_VERSION
from tracevault_sim import scenarios as sc

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MS = 1_000  # microseconds per millisecond

MS_PER_OUTPUT_TOKEN = {"claude-haiku-5-5": 5.0, "claude-sonnet-5-5": 12.0, "claude-opus-5-5": 22.0}
TIMEOUT_MS = {"LLM_CALL": 30_000, "TOOL_CALL": 10_000, "RETRIEVAL": 5_000}
# (error probability, timeout probability) per attempt, outside incidents
BASELINE_FAILURE = {
    "LLM_CALL": (0.010, 0.003),
    "TOOL_CALL": (0.015, 0.005),
    "RETRIEVAL": (0.005, 0.002),
}
INCIDENT_FAILURE = (0.30, 0.10)
MAX_ATTEMPTS = 3
# (error_type, message, retryable, weight)
ERRORS: dict[str, list[tuple[str, str, bool, int]]] = {
    "LLM_CALL": [
        ("RateLimitError", "429 rate_limit_error: too many requests", True, 5),
        ("APIConnectionError", "connection reset by peer", True, 2),
        ("OverloadedError", "529 overloaded_error: the model is overloaded", True, 2),
        ("InvalidRequestError", "400 invalid_request_error: prompt is too long", False, 1),
    ],
    "TOOL_CALL": [
        ("ToolExecutionError", "tool failed: upstream returned 502", True, 5),
        ("HTTPError", "503 Service Unavailable", True, 3),
        ("ValidationError", "tool arguments failed validation", False, 1),
    ],
    "RETRIEVAL": [("VectorStoreError", "vector index unavailable", True, 1)],
}
REGIONS = ("us-east-1", "eu-west-1", "ap-south-1")

FIRST = ("ana", "ravi", "mei", "lukas", "sofia", "omar", "priya", "jonas", "chen", "amara")
LAST = ("lopez", "sharma", "tanaka", "muller", "rossi", "haddad", "iyer", "berg", "wu", "okafor")
SUPPORT_ASKS = (
    "Where is my order {order}?",
    "I was charged twice for order {order}.",
    "Can I change the delivery address for {order}?",
    "How do I reset my password?",
    "The item in {order} arrived damaged.",
)
RESEARCH_TOPICS = (
    "compare vector databases for a small team",
    "summarize recent work on agent evaluation",
    "what changed in the latest Iceberg spec",
    "pros and cons of columnar formats for logs",
    "how do teams price LLM features",
)
SQL_ASKS = (
    "Which region had the most signups last week?",
    "What is the average order value by month?",
    "List the top customers by revenue this quarter.",
    "How many tickets were reopened after closing?",
)
REPLIES = ("Thanks for reaching out.", "Here is what I found.", "Done.", "I have updated it.")


def iso(us: int) -> str:
    return (EPOCH + timedelta(microseconds=us)).isoformat(timespec="microseconds")


def _dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


class _Failed(Exception):
    """A leaf exhausted its attempts (or hit a non-retryable error): the agent gives up."""

    def __init__(self, error_type: str, message: str, at_us: int) -> None:
        super().__init__(message)
        self.error_type, self.message, self.at_us = error_type, message, at_us


# ---------------------------------------------------------------------------- day state


@dataclass
class _Truth:
    pii: dict[str, str] = field(default_factory=dict)  # event_id -> pii kind
    truncated: set[str] = field(default_factory=set)  # event_ids
    runaway_traces: list[str] = field(default_factory=list)


class _Day:
    def __init__(self, d: date, seed: str, traces_per_day: int) -> None:
        self.date = d
        self.rng = sc.seeded_rng(seed, f"day:{d.isoformat()}")
        self.incidents = sc.incidents_for_day(d, seed)
        self.traces_per_day = traces_per_day
        self.spans: list[dict[str, Any]] = []
        self.truth = _Truth()
        self.traces = 0
        self.last_session: dict[str, str] = {}

    def hex_id(self, bits: int) -> str:
        return f"{(self.rng.getrandbits(bits) or 1):0{bits // 4}x}"

    def uuid7(self, ts_us: int) -> str:
        """A valid UUIDv7 (time-ordered) whose random bits come from the seeded RNG."""
        value = ((ts_us // MS) & ((1 << 48) - 1)) << 80
        value |= 0x7 << 76 | self.rng.getrandbits(12) << 64
        value |= 0b10 << 62 | self.rng.getrandbits(62)
        h = f"{value:032x}"
        return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"

    def incident(self, agent: str, at_us: int, kind: str) -> sc.Incident | None:
        at = EPOCH + timedelta(microseconds=at_us)
        for inc in self.incidents:
            if inc.kind == kind and inc.active(agent, at):
                return inc
        return None


# ---------------------------------------------------------------------------- one trace


class _Trace:
    def __init__(self, day: _Day, persona: sc.Persona, start_us: int) -> None:
        self.day, self.rng, self.persona = day, day.rng, persona
        self.trace_id = day.hex_id(128)
        self.start_us = start_us
        self.session_id = self._session()
        self.attributes = {"region": self.rng.choice(REGIONS)}

    def _session(self) -> str | None:
        if self.persona.name != "support-triage-agent":
            return None
        last = self.day.last_session.get(self.persona.name)
        if last is not None and self.rng.random() < 0.4:
            return last  # a follow-up message in the same conversation
        session = f"sess-{self.day.hex_id(64)}"
        self.day.last_session[self.persona.name] = session
        return session

    # -- emitting

    def emit(
        self,
        span_id: str,
        parent: str | None,
        span_type: str,
        name: str,
        start_us: int,
        end_us: int,
        *,
        status: str = "OK",
        attempt: int = 1,
        provider: str | None = None,
        model: str | None = None,
        tool: str | None = None,
        error: tuple[str, str] | None = None,
        tokens: tuple[int, int] | None = None,
        payloads: tuple[str | None, str | None] = (None, None),
        truncated: bool = False,
    ) -> str:
        event_id = self.day.uuid7(end_us)
        record: dict[str, Any] = {
            "event_id": event_id,
            "schema_version": 1,
            "trace_id": self.trace_id,
            "span_id": span_id,
            "parent_span_id": parent,
            "session_id": self.session_id,
            "agent_name": self.persona.name,
            "span_type": span_type,
            "span_name": name,
            "provider": provider,
            "model_name": model,
            "tool_name": tool,
            "status": status,
            "attempt": attempt,
            "error_type": error[0] if error else None,
            "error_message": error[1] if error else None,
            "input_tokens": tokens[0] if tokens else None,
            "output_tokens": tokens[1] if tokens else None,
            "start_time": iso(start_us),
            "end_time": iso(end_us),
            "input_payload": payloads[0],
            "output_payload": payloads[1],
            "payload_truncated": truncated,
            "attributes": dict(self.attributes),
            "environment": "prod",
            "sdk_version": SDK_VERSION,
        }
        if span_type == "LLM_CALL" and tokens and self.persona.name in sc.V2_AGENTS:
            record["schema_version"] = 2
            cached = 0
            if self.rng.random() < sc.CACHE_HIT_RATE:
                cached = int(tokens[0] * self.rng.uniform(0.4, 0.9))
            record["cached_input_tokens"] = cached
            record["reasoning_tokens"] = int(tokens[1] * self.rng.uniform(0.1, 0.5))
        self.day.spans.append(record)
        return event_id

    def gap(self) -> int:
        return self.rng.randint(2, 40) * MS

    # -- leaves (LLM / tool / retrieval calls) with retries

    def _outcome(self, span_type: str, at_us: int) -> tuple[str, tuple[str, str, bool] | None]:
        in_incident = self.day.incident(self.persona.name, at_us, "errors") is not None
        p_err, p_timeout = INCIDENT_FAILURE if in_incident else BASELINE_FAILURE[span_type]
        r = self.rng.random()
        if r < p_timeout:
            ms = TIMEOUT_MS[span_type]
            return "TIMEOUT", ("TimeoutError", f"timed out after {ms} ms", True)
        if r < p_timeout + p_err:
            options = ERRORS[span_type]
            etype, msg, retryable, _ = self.rng.choices(options, weights=[o[3] for o in options])[0]
            return "ERROR", (etype, msg, retryable)
        return "OK", None

    def _duration_us(
        self, span_type: str, at_us: int, base_ms: float, model: str | None, out_tokens: int
    ) -> int:
        if span_type == "LLM_CALL" and model is not None:
            ms = self.rng.lognormvariate(math.log(450), 0.35)
            ms += out_tokens * MS_PER_OUTPUT_TOKEN[model] * self.rng.uniform(0.85, 1.15)
        else:
            ms = self.rng.lognormvariate(math.log(base_ms), 0.5)
        slow = self.day.incident(self.persona.name, at_us, "latency")
        if slow is not None:
            ms *= slow.latency_factor
        return max(MS, int(ms * MS))

    def call(
        self,
        parent: str,
        t: int,
        span_type: str,
        name: str,
        *,
        base_ms: float = 100.0,
        model: str | None = None,
        tool: str | None = None,
        tokens: tuple[int, int] | None = None,
        prompt: str | None = None,
        args: dict[str, Any] | None = None,
        result: Any = None,
    ) -> int:
        """One logical call: up to MAX_ATTEMPTS sibling spans. Returns the time after it.
        Every attempt re-sends the same request, so all attempts share one input payload."""
        in_payload, truncated, pii_kind = self._input_payload(span_type, model, prompt, args)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            status, err = self._outcome(span_type, t)
            out_tokens = tokens[1] if tokens else 0
            if status == "TIMEOUT":
                dur = TIMEOUT_MS[span_type] * MS
            else:
                dur = self._duration_us(span_type, t, base_ms, model, out_tokens)
            out_payload = None
            if status == "OK":
                out_payload = (
                    _dumps(result)
                    if span_type != "LLM_CALL"
                    else _dumps({"content": self.rng.choice(REPLIES), "stop_reason": "end_turn"})
                )
            span_tokens = (
                tokens if (tokens and status == "OK") else ((tokens[0], 0) if tokens else None)
            )
            event_id = self.emit(
                self.day.hex_id(64),
                parent,
                span_type,
                name,
                t,
                t + dur,
                status=status,
                attempt=attempt,
                provider="anthropic" if model else None,
                model=model,
                tool=tool,
                error=(err[0], err[1]) if err else None,
                tokens=span_tokens,
                payloads=(in_payload, out_payload),
                truncated=truncated,
            )
            if pii_kind:
                self.day.truth.pii[event_id] = pii_kind
            if truncated:
                self.day.truth.truncated.add(event_id)
            t += dur + self.gap()
            if status == "OK":
                return t
            assert err is not None
            if not err[2] or attempt == MAX_ATTEMPTS:
                raise _Failed(err[0], err[1], t)
            t += self.rng.randint(200, 2000) * MS  # client backoff before the retry
        raise AssertionError("unreachable")

    def _input_payload(
        self, span_type: str, model: str | None, prompt: str | None, args: dict[str, Any] | None
    ) -> tuple[str | None, bool, str | None]:
        if span_type != "LLM_CALL":
            return (_dumps(args) if args is not None else None), False, None
        text, pii_kind = prompt or "", None
        if self.rng.random() < sc.PII_RATE:
            pii_kind = self.rng.choice(("email", "phone", "card", "api_key"))
            text += " " + self._pii_sentence(pii_kind)
        truncated = False
        if self.rng.random() < sc.TRUNCATION_RATE:
            text += "\n\nContext:\n" + self._long_context()
        payload = _dumps({"model": model, "messages": [{"role": "user", "content": text}]})
        if len(payload) > MAX_PAYLOAD_CHARS:
            payload, truncated = payload[:MAX_PAYLOAD_CHARS], True
        return payload, truncated, pii_kind

    def _pii_sentence(self, kind: str) -> str:
        rng = self.rng
        if kind == "email":
            email = f"{rng.choice(FIRST)}.{rng.choice(LAST)}{rng.randint(1, 99)}@example.com"
            return f"You can reach me at {email}."
        if kind == "phone":
            return f"Call me on +1 ({rng.randint(201, 989)}) 555-{rng.randint(0, 9999):04d}."
        if kind == "card":
            digits = "4" + "".join(rng.choice(string.digits) for _ in range(15))
            return "My card is " + " ".join(digits[i : i + 4] for i in range(0, 16, 4)) + "."
        key = "".join(rng.choice(string.ascii_letters + string.digits) for _ in range(24))
        return f"Here is my key sk-test-{key} if you need it."

    def _long_context(self) -> str:
        words = ("lakehouse", "agent", "latency", "token", "snapshot", "schema", "query", "trace")
        return " ".join(self.rng.choice(words) for _ in range(2500))

    # -- composite steps

    def step(self, parent: str, t: int, name: str, body: Callable[[str, int], int]) -> int:
        span_id = self.day.hex_id(64)
        try:
            end = body(span_id, t + self.gap())
        except _Failed as failed:
            end = failed.at_us + MS
            self.emit(
                span_id,
                parent,
                "AGENT_STEP",
                name,
                t,
                end,
                status="ERROR",
                error=(failed.error_type, failed.message),
            )
            raise _Failed(failed.error_type, failed.message, end) from None
        end += self.rng.randint(1, 10) * MS
        self.emit(span_id, parent, "AGENT_STEP", name, t, end)
        return end

    def run(self, body: Callable[[str, int], int]) -> None:
        root = self.day.hex_id(64)
        t0 = self.start_us
        status, error = "OK", None
        try:
            end = body(root, t0 + self.gap())
            if self.day.incident(self.persona.name, t0, "runaway") and self.rng.random() < 0.35:
                end = self._runaway(root, end)
        except _Failed as failed:
            end, status = failed.at_us, "ERROR"
            error = (failed.error_type, f"agent gave up: {failed.message}")
        end += self.rng.randint(1, 10) * MS
        self.emit(
            root, None, "AGENT_STEP", self.persona.root_span, t0, end, status=status, error=error
        )
        self.day.traces += 1

    def _runaway(self, root: str, t: int) -> int:
        """The agent keeps calling the same tool without making progress (5-8 times)."""
        tool = self.persona.loop_tool
        for _ in range(self.rng.randint(5, 8)):
            dur = self._duration_us("TOOL_CALL", t, 150, None, 0)
            self.emit(
                self.day.hex_id(64),
                root,
                "TOOL_CALL",
                tool,
                t,
                t + dur,
                tool=tool,
                payloads=(_dumps({"retry_reason": "no progress"}), _dumps({"ok": True})),
            )
            t += dur + self.gap()
        self.day.truth.runaway_traces.append(self.trace_id)
        return t


# ---------------------------------------------------------------------------- personas


def _order(rng: random.Random) -> str:
    return f"A-{rng.randint(10000, 99999)}"


def _support(tr: _Trace) -> Callable[[str, int], int]:
    rng = tr.rng

    def body(root: str, t: int) -> int:
        order = _order(rng)
        ask = rng.choice(SUPPORT_ASKS).format(order=order)
        t = tr.call(
            root,
            t,
            "LLM_CALL",
            "classify_intent",
            model="claude-haiku-5-5",
            tokens=(rng.randint(300, 900), rng.randint(10, 40)),
            prompt=f"Classify this customer message: {ask}",
        )
        t = tr.call(
            root,
            t,
            "RETRIEVAL",
            "search_kb",
            base_ms=80,
            args={"query": ask, "top_k": 5},
            result={"hits": rng.randint(1, 5)},
        )
        if rng.random() < 0.7:
            t = tr.call(
                root,
                t,
                "TOOL_CALL",
                "lookup_order",
                base_ms=180,
                tool="lookup_order",
                args={"order_id": order},
                result={"status": "shipped"},
            )
        t = tr.call(
            root,
            t,
            "LLM_CALL",
            "draft_reply",
            model="claude-sonnet-5-5",
            tokens=(rng.randint(1500, 4000), rng.randint(150, 400)),
            prompt=f"Customer message: {ask}",
        )
        if rng.random() < 0.15:
            t = tr.call(
                root,
                t,
                "TOOL_CALL",
                "create_ticket",
                base_ms=250,
                tool="create_ticket",
                args={"order_id": order, "priority": "normal"},
                result={"ok": True},
            )
        return tr.call(
            root,
            t,
            "TOOL_CALL",
            "send_reply",
            base_ms=120,
            tool="send_reply",
            args={"channel": "email"},
            result={"delivered": True},
        )

    return body


def _research(tr: _Trace) -> Callable[[str, int], int]:
    rng = tr.rng

    def body(root: str, t: int) -> int:
        topic = rng.choice(RESEARCH_TOPICS)
        t = tr.call(
            root,
            t,
            "LLM_CALL",
            "plan_research",
            model="claude-sonnet-5-5",
            tokens=(rng.randint(600, 1200), rng.randint(120, 300)),
            prompt=f"Plan research on: {topic}",
        )
        for i in range(rng.randint(2, 3)):

            def investigate(step: str, t: int, i: int = i) -> int:
                t = tr.call(
                    step,
                    t,
                    "TOOL_CALL",
                    "web_search",
                    base_ms=600,
                    tool="web_search",
                    args={"q": f"{topic} part {i + 1}"},
                    result={"results": 8},
                )
                return tr.call(
                    step,
                    t,
                    "TOOL_CALL",
                    "fetch_page",
                    base_ms=700,
                    tool="fetch_page",
                    args={"rank": 1},
                    result={"bytes": rng.randint(2000, 90000)},
                )

            t = tr.step(root, t, "investigate", investigate)
        return tr.call(
            root,
            t,
            "LLM_CALL",
            "synthesize",
            model="claude-opus-5-5",
            tokens=(rng.randint(6000, 12000), rng.randint(600, 1200)),
            prompt=f"Write a short report on: {topic}",
        )

    return body


def _code_review(tr: _Trace) -> Callable[[str, int], int]:
    rng = tr.rng

    def body(root: str, t: int) -> int:
        pr = rng.randint(100, 9999)
        t = tr.call(
            root,
            t,
            "TOOL_CALL",
            "fetch_diff",
            base_ms=300,
            tool="fetch_diff",
            args={"pr": pr},
            result={"files": rng.randint(1, 12)},
        )
        for _ in range(rng.randint(1, 4)):
            t = tr.call(
                root,
                t,
                "LLM_CALL",
                "review_file",
                model="claude-sonnet-5-5",
                tokens=(rng.randint(2000, 8000), rng.randint(200, 600)),
                prompt=f"Review this file from PR #{pr} for bugs and style issues.",
            )
        t = tr.call(
            root,
            t,
            "LLM_CALL",
            "summarize_review",
            model="claude-haiku-5-5",
            tokens=(rng.randint(800, 2000), rng.randint(80, 200)),
            prompt=f"Summarize the review of PR #{pr}.",
        )
        return tr.call(
            root,
            t,
            "TOOL_CALL",
            "post_review_comment",
            base_ms=200,
            tool="post_review_comment",
            args={"pr": pr},
            result={"ok": True},
        )

    return body


def _sql(tr: _Trace) -> Callable[[str, int], int]:
    rng = tr.rng

    def body(root: str, t: int) -> int:
        ask = rng.choice(SQL_ASKS)
        t = tr.call(
            root,
            t,
            "RETRIEVAL",
            "fetch_schema",
            base_ms=60,
            args={"tables": rng.randint(3, 12)},
            result={"columns": rng.randint(20, 90)},
        )
        t = tr.call(
            root,
            t,
            "LLM_CALL",
            "generate_sql",
            model="claude-sonnet-5-5",
            tokens=(rng.randint(1200, 2500), rng.randint(80, 250)),
            prompt=f"Write SQL to answer: {ask}",
        )
        t = tr.call(
            root,
            t,
            "TOOL_CALL",
            "run_query",
            base_ms=700,
            tool="run_query",
            args={"dialect": "duckdb"},
            result={"rows": rng.randint(1, 500)},
        )
        return tr.call(
            root,
            t,
            "LLM_CALL",
            "explain_result",
            model="claude-haiku-5-5",
            tokens=(rng.randint(800, 2000), rng.randint(100, 300)),
            prompt=f"Explain the query result for: {ask}",
        )

    return body


BUILDERS: dict[str, Callable[[_Trace], Callable[[str, int], int]]] = {
    "support-triage-agent": _support,
    "research-assistant": _research,
    "code-review-agent": _code_review,
    "sql-analyst-agent": _sql,
}


# ---------------------------------------------------------------------------- delivery chaos


def _corrupt(event: dict[str, Any], kind: str) -> dict[str, Any]:
    bad = dict(event)
    if kind == "wrong_type":
        bad["input_tokens"] = "lots"
    elif kind == "missing_field":
        del bad["trace_id"]
    elif kind == "unknown_field":
        bad["debug_info"] = "left in by a buggy client"
    elif kind == "bad_id":
        bad["span_id"] = "not-a-span-id"
    elif kind == "bad_time":
        bad["start_time"], bad["end_time"] = event["end_time"], event["start_time"]
    return bad


INVALID_KINDS = ("wrong_type", "missing_field", "unknown_field", "bad_id", "bad_time")
GARBAGE_KINDS = ("truncated_json", "html_error_page", "json_array", "missing_events_key")


def _garbage(kind: str, sample: bytes) -> bytes:
    if kind == "truncated_json":
        return sample[: max(1, len(sample) // 3)]
    if kind == "html_error_page":
        return b"<html><body><h1>502 Bad Gateway</h1></body></html>"
    if kind == "json_array":
        return b"[1,2,3]"
    return b'{"spans":[]}'


@dataclass(frozen=True)
class DayResult:
    date: date
    spans: list[dict[str, Any]]  # every generated span, clean, in emission order
    deliveries: list[tuple[bytes, datetime]]  # (uncompressed request body, delivery time)
    labels: dict[str, Any]
    digest: str

    @property
    def bodies(self) -> list[bytes]:
        return [body for body, _ in self.deliveries]


def _batch_body(events: list[dict[str, Any]]) -> bytes:
    return json.dumps({"events": events}, separators=(",", ":")).encode()


def generate_day(
    d: date, *, traces_per_day: int = sc.TRACES_PER_DAY, seed: str = sc.DEFAULT_SEED
) -> DayResult:
    day = _Day(d, seed, traces_per_day)
    rng = day.rng
    midnight = int((datetime(d.year, d.month, d.day, tzinfo=UTC) - EPOCH).total_seconds()) * 10**6

    # 1. generation
    for hour in range(24):
        for persona in sc.AGENTS:
            n = _poisson(rng, sc.expected_traces(d, hour, persona, traces_per_day))
            offsets = sorted(rng.randrange(3600 * 10**6) for _ in range(n))
            for off in offsets:
                trace = _Trace(day, persona, midnight + hour * 3600 * 10**6 + off)
                trace.run(BUILDERS[persona.name](trace))

    spans = sorted(day.spans, key=lambda s: s["end_time"])  # ISO strings sort chronologically

    # 2. delivery chaos
    invalid: Counter[str] = Counter()
    invalid_ids: set[str] = set()
    stream: list[dict[str, Any]] = []
    for s in spans:
        if rng.random() < sc.INVALID_RATE:
            kind = rng.choice(INVALID_KINDS)
            invalid[kind] += 1
            invalid_ids.add(s["event_id"])
            stream.append(_corrupt(s, kind))
        else:
            stream.append(s)

    batches = [stream[i : i + sc.BATCH_SIZE] for i in range(0, len(stream), sc.BATCH_SIZE)]
    resend: dict[int, list[dict[str, Any]]] = {}
    duplicates = 0
    for i, batch in enumerate(batches):
        for e in batch:
            if e["event_id"] not in invalid_ids and rng.random() < sc.DUPLICATE_RATE:
                resend.setdefault(i + 1 + rng.randrange(3), []).append(e)
                duplicates += 1
    for _ in range(len(batches), (max(resend) + 1) if resend else 0):
        batches.append([])
    for i, extra in resend.items():
        batches[i] = batches[i] + extra
    batches = [b for b in batches if b]  # a re-send can skip past an index that got no extras

    deliveries: list[tuple[bytes, datetime]] = []
    for batch in batches:
        last_end = max(datetime.fromisoformat(e["end_time"]) for e in batch)
        delay = timedelta(milliseconds=rng.randint(500, 3000))
        deliveries.append((_batch_body(batch), last_end + delay))

    garbage: Counter[str] = Counter()
    for _ in range(rng.choice(sc.GARBAGE_BODIES_PER_DAY)):
        kind = rng.choice(GARBAGE_KINDS)
        garbage[kind] += 1
        pos = rng.randrange(len(deliveries) + 1)
        at = deliveries[pos - 1][1] if pos > 0 else EPOCH + timedelta(microseconds=midnight)
        sample = deliveries[0][0] if deliveries else b"{}"
        deliveries.insert(pos, (_garbage(kind, sample), at))

    # 3. ground truth (over events the gateway will accept, unless noted)
    valid = [s for s in spans if s["event_id"] not in invalid_ids]
    roots_lost = sum(
        1 for s in spans if s["event_id"] in invalid_ids and s["parent_span_id"] is None
    )
    labels: dict[str, Any] = {
        "date": d.isoformat(),
        "seed": seed,
        "traces_per_day_target": traces_per_day,
        "traces": day.traces,
        "spans": len(spans),
        "valid_unique_events": len(valid),
        "duplicate_sends": duplicates,
        "invalid_events": sum(invalid.values()),
        "invalid_kinds": dict(sorted(invalid.items())),
        "garbage_bodies": sum(garbage.values()),
        "garbage_kinds": dict(sorted(garbage.items())),
        "bodies": len(deliveries),
        "expected_accepted": len(valid) + duplicates,
        "expected_dlq_records": sum(invalid.values()) + sum(garbage.values()),
        "traces_missing_root": roots_lost,
        "error_spans": sum(s["status"] == "ERROR" for s in valid),
        "timeout_spans": sum(s["status"] == "TIMEOUT" for s in valid),
        "retry_spans": sum(s["attempt"] > 1 for s in valid),
        "truncated_payloads": sum(s["event_id"] in day.truth.truncated for s in valid),
        "pii_event_ids": sorted(s["event_id"] for s in valid if s["event_id"] in day.truth.pii),
        "pii_kinds": dict(
            sorted(
                Counter(
                    day.truth.pii[s["event_id"]] for s in valid if s["event_id"] in day.truth.pii
                ).items()
            )
        ),
        "incidents": [i.label() for i in day.incidents],
        "runaway_trace_ids": sorted(day.truth.runaway_traces),
    }

    digest = hashlib.sha256()
    for body, _ in deliveries:
        digest.update(hashlib.sha256(body).digest())
    digest.update(json.dumps(labels, sort_keys=True).encode())
    return DayResult(d, spans, deliveries, labels, digest.hexdigest())


def _poisson(rng: random.Random, lam: float) -> int:
    """Knuth's method: exact and deterministic for the small means used here (< ~200)."""
    if lam <= 0:
        return 0
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1
