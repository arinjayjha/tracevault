"""HTTP transport to the gateway, plus the retry policy shared by the exporter and simulator.

Retrying is safe because every event carries an idempotent `event_id`: a batch that reached the
gateway but whose response was lost is re-sent, and Silver deduplicates on `event_id`.
"""

from __future__ import annotations

import gzip
import json
import random
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from tracevault_sdk._version import SDK_VERSION

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class TransportError(Exception):
    """A failed send. `retryable` says whether the same batch may be sent again."""

    def __init__(self, message: str, *, retryable: bool, retry_after: float | None = None):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after


@dataclass(frozen=True)
class RetryPolicy:
    """Full-jitter exponential backoff (delay ~ U(0, min(max, base * 2^(attempt-1)))) that
    waits at least as long as the server's Retry-After, capped at `retry_after_max`."""

    max_retries: int = 5
    backoff_base: float = 0.5
    backoff_max: float = 30.0
    retry_after_max: float = 60.0

    def delay(self, attempt: int, retry_after: float | None, rng: random.Random) -> float:
        jitter = rng.uniform(0.0, min(self.backoff_max, self.backoff_base * 2 ** (attempt - 1)))
        if retry_after is None:
            return jitter
        return max(jitter, min(retry_after, self.retry_after_max))


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())


def encode_batch(events: Sequence[dict[str, Any]]) -> bytes:
    """The uncompressed JSON body the gateway expects: {"events": [...]}."""
    return json.dumps({"events": list(events)}, separators=(",", ":")).encode()


class HttpTransport:
    def __init__(
        self,
        endpoint: str,
        api_key: str,
        *,
        timeout: float = 10.0,
        http_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._url = endpoint.rstrip("/") + "/v1/traces/batch"
        self._http = httpx.Client(
            timeout=timeout,
            transport=http_transport,
            headers={
                "authorization": f"Bearer {api_key}",
                "content-type": "application/json",
                "content-encoding": "gzip",
                "user-agent": f"tracevault-sdk/{SDK_VERSION}",
            },
        )

    def send(self, events: Sequence[dict[str, Any]]) -> int:
        """Send one batch; return how many events the gateway rejected (they go to its DLQ)."""
        response = self.post_body(encode_batch(events))
        rejected = response.get("rejected", [])
        return len(rejected) if isinstance(rejected, list) else 0

    def post_body(self, body: bytes) -> dict[str, Any]:
        """POST an uncompressed body (gzipped here). Raises TransportError on failure."""
        try:
            resp = self._http.post(self._url, content=gzip.compress(body, mtime=0))
        except httpx.TransportError as exc:  # connect/read errors and timeouts
            raise TransportError(f"{type(exc).__name__}: {exc}", retryable=True) from exc
        if resp.is_success:
            try:
                data: dict[str, Any] = resp.json()
            except ValueError:
                data = {}
            return data
        raise TransportError(
            f"gateway returned HTTP {resp.status_code}",
            retryable=resp.status_code in RETRYABLE_STATUS,
            retry_after=_parse_retry_after(resp.headers.get("retry-after")),
        )

    def close(self) -> None:
        self._http.close()
