"""Trace context propagation with contextvars.

contextvars follow asyncio tasks automatically (each task starts with a copy of its creator's
context), but NOT work submitted to a ThreadPoolExecutor: a pool thread runs in its own empty
context, so a span started there begins a new trace. `wrap(fn)` captures the caller's context
so the function runs as a child of the current span in whichever thread executes it.
"""

from __future__ import annotations

import contextvars
import functools
from collections.abc import Callable
from typing import TYPE_CHECKING, ParamSpec, TypeVar

if TYPE_CHECKING:
    from tracevault_sdk.tracing import ActiveSpan

P = ParamSpec("P")
R = TypeVar("R")

CURRENT_SPAN: contextvars.ContextVar[ActiveSpan | None] = contextvars.ContextVar(
    "tracevault_current_span", default=None
)


def wrap[**P, R](fn: Callable[P, R]) -> Callable[P, R]:
    """Bind `fn` to the current trace context, e.g. `pool.submit(wrap(work), item)`.

    Each call runs in a fresh copy of the captured context, so the wrapped function may run in
    many threads at once (one Context object can't be entered by two threads concurrently).
    """
    captured = contextvars.copy_context()

    @functools.wraps(fn)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        return captured.copy().run(fn, *args, **kwargs)

    return run
