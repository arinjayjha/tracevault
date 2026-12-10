"""Background batch exporter: the only thing between the host app and the network.

Guarantees to the host app:
- `export()` never blocks on I/O and never raises. Memory is bounded: the queue keeps at most
  `max_queue_size` events and, when full, drops the OLDEST event and counts it.
- A daemon thread sends batches every `flush_interval` seconds or every `max_batch_size` events,
  retrying transient failures (full-jitter backoff, honoring Retry-After). Re-sending is safe
  because `event_id` is idempotent.
- Works from sync and async code alike (a thread, not an asyncio.Queue), survives fork()
  (the child starts with an empty queue and its own worker), and flushes at interpreter exit.

Every exported event ends up in exactly one of: sent, failed (permanent error, retries exhausted
or abandoned at shutdown) or dropped (evicted from a full queue or exported after shutdown).
"""

from __future__ import annotations

import atexit
import os
import random
import threading
import time
import weakref
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from pydantic import BaseModel

from tracevault_sdk.transport import RetryPolicy, TransportError

Event = BaseModel | dict[str, Any]


class Transport(Protocol):
    def send(self, events: Sequence[dict[str, Any]]) -> int:
        """Deliver one batch; return the number the server rejected. Raise TransportError."""
        ...


class SpanExporter(Protocol):
    def export(self, event: Event) -> None: ...
    def flush(self, timeout: float | None = None) -> bool: ...
    def shutdown(self, timeout: float = 5.0) -> bool: ...


@dataclass(frozen=True)
class ExporterStats:
    enqueued: int
    sent: int
    dropped: int
    failed: int
    rejected: int  # delivered, but refused by the gateway's validation (in its DLQ)
    retries: int
    batches: int
    queued: int


class _Abandon(Exception):
    """Shutdown deadline passed while a batch was waiting to be retried."""


class BatchExporter:
    def __init__(
        self,
        transport: Transport,
        *,
        max_queue_size: int = 10_000,
        max_batch_size: int = 500,
        flush_interval: float = 2.0,
        retry: RetryPolicy | None = None,
    ) -> None:
        if max_queue_size < 1 or max_batch_size < 1:
            raise ValueError("max_queue_size and max_batch_size must be >= 1")
        self._transport = transport
        self._max_batch = max_batch_size
        self._interval = flush_interval
        self._retry = retry or RetryPolicy()
        self._queue: deque[tuple[int, Event]] = deque(maxlen=max_queue_size)
        self._init_runtime_state()
        self._enqueued = self._sent = self._dropped = self._failed = 0
        self._rejected = self._retries = self._batches = 0
        _LIVE_EXPORTERS.add(self)

    def _init_runtime_state(self) -> None:
        """Locks, worker and queue: everything that must be rebuilt in a forked child."""
        self._cv = threading.Condition(threading.Lock())
        self._queue.clear()
        self._worker: threading.Thread | None = None
        self._pid = os.getpid()
        self._seq = 0  # sequence number of the next exported event
        self._inflight_from: int | None = None  # lowest seq of the batch being sent
        self._flush_through = 0  # send immediately while queued events have seq < this
        self._next_send = 0.0
        self._closed = False  # no new events accepted
        self._abandon = False  # shutdown deadline passed: stop retrying
        self._rng = random.Random()

    # ------------------------------------------------------------------ host-app facing API

    def export(self, event: Event) -> None:
        try:
            if os.getpid() != self._pid:
                self._after_fork()
            with self._cv:
                if self._closed:
                    self._dropped += 1
                    return
                if len(self._queue) == self._queue.maxlen:
                    self._dropped += 1  # deque evicts the oldest event on append
                self._queue.append((self._seq, event))
                self._seq += 1
                self._enqueued += 1
                if len(self._queue) == 1:
                    self._next_send = time.monotonic() + self._interval
                    self._cv.notify_all()
                elif len(self._queue) >= self._max_batch:
                    self._cv.notify_all()
                self._ensure_worker_locked()
        except Exception:  # never raise into the host app
            pass

    def flush(self, timeout: float | None = 5.0) -> bool:
        """Send everything exported before this call. True if it all left the queue in time
        (sent, failed or dropped); False on timeout."""
        try:
            if os.getpid() != self._pid:
                self._after_fork()
            with self._cv:
                target = self._seq
                self._flush_through = max(self._flush_through, target)
                self._ensure_worker_locked()
                self._cv.notify_all()
                return self._cv.wait_for(lambda: self._done_through(target), timeout)
        except Exception:
            return False

    def shutdown(self, timeout: float = 5.0) -> bool:
        """Flush, then stop the worker. Later exports are dropped. False if it timed out."""
        try:
            with self._cv:
                self._closed = True
                self._cv.notify_all()
                worker = self._worker
            if worker is None or not worker.is_alive():
                return not self._queue
            worker.join(timeout)
            if worker.is_alive():
                with self._cv:
                    self._abandon = True
                    self._cv.notify_all()
                return False
            return True
        except Exception:
            return False

    def stats(self) -> ExporterStats:
        with self._cv:
            return ExporterStats(
                enqueued=self._enqueued,
                sent=self._sent,
                dropped=self._dropped,
                failed=self._failed,
                rejected=self._rejected,
                retries=self._retries,
                batches=self._batches,
                queued=len(self._queue),
            )

    # ------------------------------------------------------------------ internals

    def _done_through(self, target: int) -> bool:
        queue_clear = not self._queue or self._queue[0][0] >= target
        inflight_clear = self._inflight_from is None or self._inflight_from >= target
        return queue_clear and inflight_clear

    def _ensure_worker_locked(self) -> None:
        if (self._worker is None or not self._worker.is_alive()) and (
            self._queue or not self._closed
        ):
            self._worker = threading.Thread(
                target=self._run, name="tracevault-exporter", daemon=True
            )
            self._worker.start()

    def _after_fork(self) -> None:
        """The child inherits the parent's queue (the parent will send those) and possibly a
        lock held by a thread that no longer exists: start over with fresh state."""
        self._init_runtime_state()

    def _ready_locked(self) -> bool:
        return bool(self._queue) and (
            len(self._queue) >= self._max_batch
            or self._queue[0][0] < self._flush_through
            or self._closed
            or time.monotonic() >= self._next_send
        )

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._ready_locked():
                    if self._closed and not self._queue:
                        self._cv.notify_all()
                        return
                    wait = None if not self._queue else max(0.0, self._next_send - time.monotonic())
                    self._cv.wait(wait)
                n = min(self._max_batch, len(self._queue))
                batch = [self._queue.popleft() for _ in range(n)]
                self._inflight_from = batch[0][0]
                self._next_send = time.monotonic() + self._interval
            try:
                self._deliver([event for _, event in batch])
            finally:
                with self._cv:
                    self._inflight_from = None
                    self._cv.notify_all()

    def _deliver(self, events: list[Event]) -> None:
        payload: list[dict[str, Any]] = []
        for event in events:
            try:
                payload.append(_to_json_dict(event))
            except Exception:
                self._count(failed=1)
        if not payload:
            return
        attempt = 0
        while True:
            attempt += 1
            try:
                rejected = self._transport.send(payload)
            except TransportError as exc:
                if not exc.retryable or attempt > self._retry.max_retries:
                    self._count(failed=len(payload))
                    return
                try:
                    self._sleep(self._retry.delay(attempt, exc.retry_after, self._rng))
                except _Abandon:
                    self._count(failed=len(payload))
                    return
                self._count(retries=1)
                continue
            except Exception:  # a bug in a custom transport must not kill the worker
                self._count(failed=len(payload))
                return
            self._count(sent=len(payload), rejected=rejected, batches=1)
            return

    def _sleep(self, seconds: float) -> None:
        with self._cv:
            if self._cv.wait_for(lambda: self._abandon, seconds):
                raise _Abandon

    def _count(self, **deltas: int) -> None:
        with self._cv:
            for name, value in deltas.items():
                attr = f"_{name}"
                setattr(self, attr, getattr(self, attr) + value)


def _to_json_dict(event: Event) -> dict[str, Any]:
    if isinstance(event, BaseModel):
        return event.model_dump(mode="json")
    if isinstance(event, dict):
        return event
    raise TypeError(f"cannot export {type(event).__name__}")


class InMemoryExporter:
    """Keeps exported events in a list: for tests and local debugging."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def export(self, event: Event) -> None:
        with self._lock:
            self.events.append(_to_json_dict(event))

    def flush(self, timeout: float | None = None) -> bool:
        return True

    def shutdown(self, timeout: float = 5.0) -> bool:
        return True

    def clear(self) -> None:
        with self._lock:
            self.events.clear()


# Exporters alive in this process: re-initialized after fork, flushed at interpreter exit.
_LIVE_EXPORTERS: weakref.WeakSet[BatchExporter] = weakref.WeakSet()


def _reinit_after_fork() -> None:
    for exporter in list(_LIVE_EXPORTERS):
        exporter._after_fork()


def _shutdown_all() -> None:
    deadline = time.monotonic() + 5.0
    for exporter in list(_LIVE_EXPORTERS):
        exporter.shutdown(timeout=max(0.0, deadline - time.monotonic()))


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reinit_after_fork)
atexit.register(_shutdown_all)
