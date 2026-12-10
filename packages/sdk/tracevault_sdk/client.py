"""Minimal synchronous client (walking skeleton). Stage 2 replaces direct sends with a
non-blocking background exporter; this class stays as its transport."""

from __future__ import annotations

import gzip
import json
import secrets
from collections.abc import Sequence
from typing import Any

import httpx
import uuid_utils

from tracevault_contracts import SpanEvent
from tracevault_sdk._version import SDK_VERSION


def new_trace_id() -> str:
    return secrets.token_hex(16)  # 32 hex chars (W3C)


def new_span_id() -> str:
    return secrets.token_hex(8)  # 16 hex chars (W3C)


def new_event_id() -> str:
    return str(uuid_utils.uuid7())


class TraceVaultClient:
    def __init__(self, endpoint: str, api_key: str, timeout: float = 10.0) -> None:
        self._url = endpoint.rstrip("/") + "/v1/traces/batch"
        self._http = httpx.Client(
            timeout=timeout,
            headers={
                "authorization": f"Bearer {api_key}",
                "content-type": "application/json",
                "content-encoding": "gzip",
                "user-agent": f"tracevault-sdk/{SDK_VERSION}",
            },
        )

    def send(self, events: Sequence[SpanEvent | dict[str, Any]]) -> dict[str, Any]:
        payload = {
            "events": [e.model_dump(mode="json") if isinstance(e, SpanEvent) else e for e in events]
        }
        body = gzip.compress(json.dumps(payload, separators=(",", ":")).encode())
        resp = self._http.post(self._url, content=body)
        resp.raise_for_status()
        data: dict[str, Any] = resp.json()
        return data

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> TraceVaultClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
