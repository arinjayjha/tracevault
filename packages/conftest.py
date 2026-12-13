"""Fixtures shared by every package's tests."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass

import pytest
import uvicorn

from tracevault_lakehouse.settings import Settings, load_settings


@dataclass(frozen=True)
class LiveGateway:
    url: str
    api_key: str
    settings: Settings


@pytest.fixture
def lite_env(tmp_path, monkeypatch) -> Settings:
    """Lite mode with all data (landing, DLQ, warehouse) under a fresh tmp dir."""
    monkeypatch.setenv("TRACEVAULT_MODE", "lite")
    monkeypatch.setenv("TRACEVAULT_DATA_DIR", str(tmp_path))
    # The Makefile exports this pointing at the repo's .data/: never let a test touch that.
    monkeypatch.setenv("TRACEVAULT_DUCKDB_PATH", str(tmp_path / "warehouse.duckdb"))
    monkeypatch.setenv("TRACEVAULT_API_KEYS", "dev-key")
    return load_settings()


@pytest.fixture
def live_gateway(lite_env: Settings) -> Iterator[LiveGateway]:
    """The real FastAPI gateway served by uvicorn on a free local port (in a thread)."""
    from tracevault_ingest.app import create_app

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(create_app(lite_env), host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        if time.monotonic() > deadline:
            raise RuntimeError("gateway did not start")
        time.sleep(0.02)
    try:
        yield LiveGateway(f"http://127.0.0.1:{port}", "dev-key", lite_env)
    finally:
        server.should_exit = True
        thread.join(10)
