"""FastAPI ingestion gateway. Run ONE worker: `uvicorn tracevault_ingest.app:app`.

Contract with clients (the SDK relies on every rule here):
- 202 {accepted, rejected:[{index, error}]}: valid events are in durable landing storage BEFORE
  this response; invalid ones are in the DLQ. One bad event never drops the batch.
- 400 bad gzip, 401 bad key, 413 too large: permanent, don't retry.
- 429 + Retry-After: the committer is behind (landing/pending backlog too big or too old).
- 503 + Retry-After: landing storage failed; nothing was acknowledged, retry the same batch.
Retries are safe because event_id is idempotent (Silver deduplicates).
"""

from __future__ import annotations

import gzip
import hmac
import logging
import os
import secrets
import threading
import time
import uuid
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response
from fsspec.implementations.local import LocalFileSystem
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, generate_latest

from tracevault_ingest.processing import hash_source_ip, process_batch
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import Settings, load_settings
from tracevault_lakehouse.storage import filesystem, list_complete_files

MAX_BODY_BYTES = 5 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 20 * 1024 * 1024  # gzip-bomb guard
STORAGE_RETRY_AFTER_S = 5

log = logging.getLogger("tracevault.gateway")


def parse_api_keys(spec: str) -> dict[str, str]:
    """`TRACEVAULT_API_KEYS`: comma-separated `name:secret` pairs (a bare `secret` is named
    `key-<n>`). Returns secret -> name."""
    keys: dict[str, str] = {}
    for n, item in enumerate((i.strip() for i in spec.split(",")), start=1):
        if not item:
            continue
        name, sep, secret = item.partition(":")
        if not sep:
            name, secret = f"key-{n}", item
        keys[secret] = name
    return keys


def _uuid7_time(name: str) -> datetime | None:
    """Landing files are named <uuid7>.jsonl.gz, so a file's age is in its name."""
    try:
        ms = uuid.UUID(name.split(".", 1)[0]).int >> 80
    except ValueError:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


@dataclass(frozen=True)
class Backlog:
    files: int
    oldest_age_s: float


class BacklogMonitor:
    """Size and age of landing/pending, re-listed at most every `cache_s` seconds."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._lock = threading.Lock()
        self._cached: Backlog | None = None
        self._at = 0.0

    def get(self) -> Backlog:
        with self._lock:
            now = time.monotonic()
            if self._cached is None or now - self._at >= self._settings.backpressure_cache_s:
                self._cached, self._at = self._measure(), now
            return self._cached

    def _measure(self) -> Backlog:
        fs, landing = filesystem(self._settings.landing_root)
        files = list_complete_files(fs, f"{landing}/pending")
        oldest = _uuid7_time(files[0].rsplit("/", 1)[-1]) if files else None
        age = (datetime.now(UTC) - oldest).total_seconds() if oldest else 0.0
        return Backlog(files=len(files), oldest_age_s=max(0.0, age))

    def overloaded(self) -> bool:
        b = self.get()
        s = self._settings
        return b.files >= s.backpressure_max_files or (
            b.files > 0 and b.oldest_age_s >= s.backpressure_max_age_s
        )


def _decompress(body: bytes) -> bytes:
    decomp = zlib.decompressobj(wbits=16 + zlib.MAX_WBITS)  # gzip container
    try:
        out = decomp.decompress(body, MAX_DECOMPRESSED_BYTES + 1)
    except (zlib.error, gzip.BadGzipFile) as exc:
        raise HTTPException(status_code=400, detail=f"invalid gzip body: {exc}") from exc
    if len(out) > MAX_DECOMPRESSED_BYTES or decomp.unconsumed_tail:
        raise HTTPException(status_code=413, detail="decompressed body too large")
    return out


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    api_keys = parse_api_keys(os.environ.get("TRACEVAULT_API_KEYS", "dev-key"))
    # Without a configured salt, hashes are only comparable within one process lifetime.
    ip_salt = os.environ.get("TRACEVAULT_IP_HASH_SALT") or secrets.token_hex(16)
    backlog = BacklogMonitor(settings)

    registry = CollectorRegistry()
    accepted_total = Counter(
        "events_accepted", "Valid events written to landing", registry=registry
    )
    rejected_total = Counter(
        "events_rejected", "Events that failed validation (sent to the DLQ)", registry=registry
    )
    dlq_total = Counter("dlq_records", "Records written to the DLQ", registry=registry)
    throttled_total = Counter(
        "backpressure_rejections", "Requests refused with 429 (backlog)", registry=registry
    )
    storage_errors_total = Counter(
        "storage_errors", "Requests refused with 503 (landing write failed)", registry=registry
    )

    app = FastAPI(title="TraceVault Ingestion Gateway", version="0.2.0")

    def authorize(request: Request) -> str:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() == "bearer":
            for secret, name in api_keys.items():
                if hmac.compare_digest(token.encode(), secret.encode()):
                    return name
        raise HTTPException(status_code=401, detail="missing or invalid API key")

    @app.post("/v1/traces/batch", status_code=202)
    async def ingest_batch(request: Request) -> JSONResponse:
        key_name = authorize(request)
        body = await request.body()
        if len(body) > MAX_BODY_BYTES:
            raise HTTPException(status_code=413, detail="body too large")
        if request.headers.get("content-encoding", "").lower() == "gzip":
            body = _decompress(body)
        if await run_in_threadpool(backlog.overloaded):
            throttled_total.inc()
            retry_after = max(1, int(settings.commit_interval_s))
            return JSONResponse(
                {"detail": "ingestion backlog is full; retry later"},
                status_code=429,
                headers={"retry-after": str(retry_after)},
            )
        ip_hash = hash_source_ip(request.client.host, ip_salt) if request.client else None
        try:
            result = await run_in_threadpool(
                process_batch, body, settings, source_ip_hash=ip_hash, api_key_id=key_name
            )
        except Exception:
            log.exception("landing/DLQ write failed")
            storage_errors_total.inc()
            return JSONResponse(
                {"detail": "storage unavailable; nothing was accepted, retry the batch"},
                status_code=503,
                headers={"retry-after": str(STORAGE_RETRY_AFTER_S)},
            )
        accepted_total.inc(result.accepted)
        rejected_total.inc(sum(1 for r in result.rejected if r["index"] is not None))
        dlq_total.inc(result.dlq_records)
        return JSONResponse(result.response(), status_code=202)

    @app.get("/health")
    async def health() -> JSONResponse:
        checks = await run_in_threadpool(_health_checks, settings)
        ok = all(v == "ok" for v in checks.values())
        return JSONResponse(
            {"status": "ok" if ok else "degraded", "mode": settings.mode, "checks": checks},
            status_code=200 if ok else 503,
        )

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    return app


def _health_checks(settings: Settings) -> dict[str, str]:
    checks: dict[str, str] = {}
    try:
        fs, landing = filesystem(settings.landing_root)
        if isinstance(fs, LocalFileSystem):
            fs.makedirs(landing, exist_ok=True)
            fs.ls(landing)
        else:  # S3: a prefix only exists once it holds objects, so check the bucket
            fs.ls(landing.split("/", 1)[0])
        checks["object_store"] = "ok"
    except Exception as exc:
        checks["object_store"] = f"error: {exc}"
    try:
        get_catalog(settings).list_namespaces()
        checks["catalog"] = "ok"
    except Exception as exc:
        checks["catalog"] = f"error: {exc}"
    return checks


app = create_app()
