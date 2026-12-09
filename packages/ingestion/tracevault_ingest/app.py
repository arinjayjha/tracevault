"""FastAPI gateway. Run with one worker: `uvicorn tracevault_ingest.app:app`."""

from __future__ import annotations

import gzip
import os
import zlib

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.settings import load_settings

MAX_BODY_BYTES = 5 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 20 * 1024 * 1024  # gzip-bomb guard

app = FastAPI(title="TraceVault Ingestion Gateway", version="0.1.0")
settings = load_settings()
API_KEYS = {k.strip() for k in os.environ.get("TRACEVAULT_API_KEYS", "dev-key").split(",") if k}


def _authorize(request: Request) -> None:
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or token not in API_KEYS:
        raise HTTPException(status_code=401, detail="missing or invalid API key")


def _decompress(body: bytes) -> bytes:
    decomp = zlib.decompressobj(wbits=16 + zlib.MAX_WBITS)  # gzip container
    try:
        out = decomp.decompress(body, MAX_DECOMPRESSED_BYTES + 1)
    except (zlib.error, gzip.BadGzipFile) as exc:
        raise HTTPException(status_code=400, detail=f"invalid gzip body: {exc}") from exc
    if len(out) > MAX_DECOMPRESSED_BYTES or decomp.unconsumed_tail:
        raise HTTPException(status_code=413, detail="decompressed body too large")
    return out


@app.post("/v1/traces/batch", status_code=202)
async def ingest_batch(request: Request) -> JSONResponse:
    _authorize(request)
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="body too large")
    if request.headers.get("content-encoding", "").lower() == "gzip":
        body = _decompress(body)
    source = request.client.host if request.client else None
    result = await run_in_threadpool(process_batch, body, settings, source=source)
    return JSONResponse(result.response(), status_code=202)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "mode": settings.mode}
