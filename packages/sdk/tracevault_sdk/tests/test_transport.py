"""HTTP transport: status classification, Retry-After, and the full-jitter backoff policy."""

from __future__ import annotations

import gzip
import json
import random
from typing import Any

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st

from tracevault_sdk.transport import HttpTransport, RetryPolicy, TransportError


def _transport(handler) -> HttpTransport:
    return HttpTransport(
        "http://gateway.test", "secret-key", http_transport=httpx.MockTransport(handler)
    )


def test_send_posts_gzipped_batch_with_bearer_key_and_returns_rejected_count():
    seen: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["auth"] = request.headers["authorization"]
        seen["encoding"] = request.headers["content-encoding"]
        seen["body"] = json.loads(gzip.decompress(request.content))
        return httpx.Response(202, json={"accepted": 1, "rejected": [{"index": 1, "error": "x"}]})

    rejected = _transport(handler).send([{"a": 1}, {"b": 2}])

    assert rejected == 1
    assert seen["url"] == "http://gateway.test/v1/traces/batch"
    assert seen["auth"] == "Bearer secret-key"
    assert seen["encoding"] == "gzip"
    assert seen["body"] == {"events": [{"a": 1}, {"b": 2}]}


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_overload_and_server_errors_are_retryable(status):
    t = _transport(lambda r: httpx.Response(status))
    with pytest.raises(TransportError) as exc:
        t.send([{}])
    assert exc.value.retryable


@pytest.mark.parametrize("status", [400, 401, 403, 413, 422])
def test_client_errors_are_permanent(status):
    t = _transport(lambda r: httpx.Response(status))
    with pytest.raises(TransportError) as exc:
        t.send([{}])
    assert not exc.value.retryable


def test_connection_errors_are_retryable():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    with pytest.raises(TransportError) as exc:
        _transport(handler).send([{}])
    assert exc.value.retryable


def test_retry_after_seconds_is_parsed():
    t = _transport(lambda r: httpx.Response(429, headers={"retry-after": "7"}))
    with pytest.raises(TransportError) as exc:
        t.send([{}])
    assert exc.value.retry_after == 7.0


def test_garbage_retry_after_is_ignored():
    t = _transport(lambda r: httpx.Response(503, headers={"retry-after": "soon"}))
    with pytest.raises(TransportError) as exc:
        t.send([{}])
    assert exc.value.retry_after is None


@given(attempt=st.integers(1, 30), seed=st.integers(0, 2**32))
def test_full_jitter_delay_stays_within_exponential_cap(attempt, seed):
    policy = RetryPolicy(max_retries=30, backoff_base=0.5, backoff_max=30.0)
    delay = policy.delay(attempt, None, random.Random(seed))
    assert 0.0 <= delay <= min(30.0, 0.5 * 2 ** (attempt - 1))


@given(retry_after=st.floats(0, 1000), seed=st.integers(0, 2**32))
def test_delay_honors_retry_after_up_to_its_cap(retry_after, seed):
    policy = RetryPolicy(retry_after_max=60.0)
    delay = policy.delay(1, retry_after, random.Random(seed))
    assert delay >= min(retry_after, 60.0)
    assert delay <= max(60.0, policy.backoff_max)
