"""Background exporter: never blocks, never raises into the host app, bounded memory."""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Sequence
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from tracevault_sdk.exporter import BatchExporter
from tracevault_sdk.transport import RetryPolicy, TransportError

FAST = RetryPolicy(max_retries=3, backoff_base=0.001, backoff_max=0.002, retry_after_max=0.002)


class FakeTransport:
    """Records successful batches. `failures` is consumed one per send attempt: an exception
    instance is raised, None means succeed. `gate` (if set) blocks sends in the creating
    process until released, so tests can hold a batch "in flight"."""

    def __init__(self, failures: Sequence[BaseException | None] = (), gated: bool = False):
        self.batches: list[list[dict[str, Any]]] = []
        self.attempts = 0
        self.failures = list(failures)
        self.entered = threading.Event()
        self.gate = threading.Event()
        if not gated:
            self.gate.set()
        self.owner_pid = os.getpid()

    def send(self, events: Sequence[dict[str, Any]]) -> int:
        self.attempts += 1
        self.entered.set()
        if os.getpid() == self.owner_pid:
            self.gate.wait(10)
        if self.failures:
            failure = self.failures.pop(0)
            if failure is not None:
                raise failure
        self.batches.append(list(events))
        return 0

    @property
    def delivered(self) -> list[int]:
        return [e["n"] for batch in self.batches for e in batch]


def ev(n: int) -> dict[str, Any]:
    return {"n": n}


def make(transport: FakeTransport, **kw: Any) -> BatchExporter:
    kw.setdefault("retry", FAST)
    kw.setdefault("flush_interval", 60.0)  # tests flush explicitly
    return BatchExporter(transport, **kw)


def test_flush_delivers_every_event_once_in_order_in_bounded_batches():
    t = FakeTransport()
    exp = make(t, max_batch_size=500)
    for i in range(1200):
        exp.export(ev(i))

    assert exp.flush(timeout=5)

    assert t.delivered == list(range(1200))
    assert max(len(b) for b in t.batches) <= 500
    stats = exp.stats()
    assert (stats.enqueued, stats.sent, stats.dropped, stats.failed) == (1200, 1200, 0, 0)
    exp.shutdown()


def test_batches_are_sent_on_the_interval_without_an_explicit_flush():
    t = FakeTransport()
    exp = make(t, flush_interval=0.05)
    exp.export(ev(1))
    assert t.entered.wait(2), "interval flush never happened"
    exp.shutdown()
    assert t.delivered == [1]


def test_full_queue_drops_oldest_events_and_counts_them():
    t = FakeTransport(gated=True)
    exp = make(t, max_queue_size=10)
    exp.export(ev(-1))
    exp.flush(timeout=0)  # nudge the worker to pick up the first event...
    assert t.entered.wait(2)  # ...which now blocks inside the transport

    for i in range(15):
        exp.export(ev(i))  # queue holds 10: events 0..4 are evicted

    t.gate.set()
    assert exp.flush(timeout=5)
    assert t.delivered == [-1, *range(5, 15)]
    assert exp.stats().dropped == 5
    exp.shutdown()


def test_export_returns_immediately_while_the_transport_is_stuck():
    t = FakeTransport(gated=True)
    exp = make(t)
    exp.export(ev(0))
    exp.flush(timeout=0)
    assert t.entered.wait(2)

    done = threading.Event()

    def produce() -> None:
        for i in range(1000):
            exp.export(ev(i))
        done.set()

    threading.Thread(target=produce).start()
    assert done.wait(2), "export() blocked on a stuck transport"
    t.gate.set()
    exp.shutdown()


def test_transient_errors_are_retried_with_the_same_batch():
    t = FakeTransport(failures=[TransportError("503", retryable=True)] * 2)
    exp = make(t)
    exp.export(ev(1))
    exp.export(ev(2))

    assert exp.flush(timeout=5)

    assert t.attempts == 3
    assert t.delivered == [1, 2]
    stats = exp.stats()
    assert (stats.sent, stats.failed, stats.retries) == (2, 0, 2)
    exp.shutdown()


def test_permanent_errors_drop_the_batch_without_retrying():
    t = FakeTransport(failures=[TransportError("400", retryable=False)])
    exp = make(t)
    exp.export(ev(1))

    assert exp.flush(timeout=5)

    assert t.attempts == 1
    assert exp.stats().failed == 1
    exp.shutdown()


def test_gives_up_after_max_retries():
    t = FakeTransport(failures=[TransportError("503", retryable=True)] * 10)
    exp = make(t)
    exp.export(ev(1))

    assert exp.flush(timeout=5)

    assert t.attempts == FAST.max_retries + 1
    assert exp.stats().failed == 1
    exp.shutdown()


def test_unexpected_transport_exception_never_reaches_the_caller_or_kills_the_worker():
    t = FakeTransport(failures=[RuntimeError("bug in transport")])
    exp = make(t)
    exp.export(ev(1))
    assert exp.flush(timeout=5)
    exp.export(ev(2))
    assert exp.flush(timeout=5)

    assert t.delivered == [2]
    assert exp.stats().failed == 1
    exp.shutdown()


def test_unserializable_event_is_counted_not_raised():
    t = FakeTransport()
    exp = make(t)
    exp.export(object())  # type: ignore[arg-type]
    exp.export(ev(1))
    assert exp.flush(timeout=5)

    assert t.delivered == [1]
    assert exp.stats().failed == 1
    exp.shutdown()


def test_pydantic_models_are_serialized_to_json_mode_dicts():
    from datetime import UTC, datetime

    from tracevault_sdk.examples.hello_trace import build_trace

    t = FakeTransport()
    exp = make(t)
    span = build_trace(datetime(2026, 1, 1, tzinfo=UTC))[0]
    exp.export(span)
    assert exp.flush(timeout=5)

    sent = t.batches[0][0]
    assert sent["event_id"] == span.event_id
    assert isinstance(sent["start_time"], str)
    json.dumps(sent)  # plain JSON types only
    exp.shutdown()


def test_shutdown_flushes_pending_events_and_later_exports_are_dropped():
    t = FakeTransport()
    exp = make(t)
    exp.export(ev(1))

    assert exp.shutdown(timeout=5)
    exp.export(ev(2))  # after shutdown: counted, never raises

    assert t.delivered == [1]
    assert exp.stats().dropped == 1


def test_shutdown_gives_up_on_a_stuck_transport_after_its_timeout():
    t = FakeTransport(gated=True)
    exp = make(t)
    exp.export(ev(1))
    exp.flush(timeout=0)
    assert t.entered.wait(2)

    assert exp.shutdown(timeout=0.2) is False
    t.gate.set()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX only")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")  # fork() with threads running
def test_forked_child_gets_a_fresh_exporter_without_the_parents_queue():
    t = FakeTransport(gated=True)
    exp = make(t)
    exp.export(ev(0))
    exp.flush(timeout=0)
    assert t.entered.wait(2)  # parent's worker is stuck in flight
    exp.export(ev(1))  # queued in the parent

    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:  # child
        try:
            exp.export(ev(100))
            ok = exp.flush(timeout=5)
            os.write(write_fd, json.dumps({"ok": ok, "delivered": t.delivered}).encode())
        finally:
            os._exit(0)
    os.close(write_fd)
    _, status = os.waitpid(pid, 0)
    child = json.loads(os.read(read_fd, 65536))
    os.close(read_fd)

    assert status == 0
    assert child == {"ok": True, "delivered": [100]}  # parent's events not re-sent
    t.gate.set()
    assert exp.flush(timeout=5)
    assert t.delivered == [0, 1]
    exp.shutdown()


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    chunks=st.lists(st.integers(1, 60), min_size=1, max_size=8),
    transient_failures=st.integers(0, 3),
    batch_size=st.integers(1, 50),
)
def test_property_no_duplicates_and_no_loss_when_queue_never_fills(
    chunks, transient_failures, batch_size
):
    t = FakeTransport(failures=[TransportError("503", retryable=True)] * transient_failures)
    exp = make(t, max_batch_size=batch_size, max_queue_size=10_000)
    n = 0
    for size in chunks:
        for _ in range(size):
            exp.export(ev(n))
            n += 1
        assert exp.flush(timeout=5)

    assert t.delivered == list(range(n))  # each event exactly once, in order
    stats = exp.stats()
    assert stats.enqueued == stats.sent == n
    assert stats.dropped == stats.failed == 0
    exp.shutdown()
