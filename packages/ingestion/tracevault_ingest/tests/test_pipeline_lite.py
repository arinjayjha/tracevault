"""End-to-end Lite mode: HTTP gateway -> landing -> committer -> Iceberg -> DuckDB mirror."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from fastapi.testclient import TestClient

from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.loader import load_bronze
from tracevault_lakehouse.settings import load_settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz
from tracevault_sdk.examples.hello_trace import build_trace

AUTH = {"authorization": "Bearer dev-key"}


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("TRACEVAULT_MODE", "lite")
    monkeypatch.setenv("TRACEVAULT_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("TRACEVAULT_API_KEYS", "dev-key")
    import importlib

    import tracevault_ingest.app as app_module

    importlib.reload(app_module)  # pick up the per-test settings
    settings = load_settings()
    catalog = get_catalog(settings)
    migrate(catalog)
    return settings, catalog, TestClient(app_module.app)


def _batch(events) -> bytes:
    return gzip.compress(json.dumps({"events": events}).encode())


def test_end_to_end_with_dlq(env):
    settings, catalog, client = env
    good = [e.model_dump(mode="json") for e in build_trace(datetime(2026, 1, 1, tzinfo=UTC))]
    bad = dict(good[0], trace_id="not-hex")
    resp = client.post(
        "/v1/traces/batch",
        content=_batch([*good, bad]),
        headers={**AUTH, "content-encoding": "gzip"},
    )
    assert resp.status_code == 202, resp.text
    assert resp.json()["accepted"] == 3
    assert [r["index"] for r in resp.json()["rejected"]] == [3]

    # Non-JSON body: exactly one DLQ record, nothing accepted.
    resp = client.post("/v1/traces/batch", content=b"{nope", headers=AUTH)
    assert resp.status_code == 202 and resp.json()["accepted"] == 0

    fs, dlq_root = filesystem(settings.dlq_root)
    dlq = [r for p in list_complete_files(fs, dlq_root) for r in read_jsonl_gz(fs, p)]
    assert len(dlq) == 2
    assert {r["event_index"] for r in dlq} == {3, None}

    from tracevault_ingest.committer import commit_once

    res = commit_once(settings, catalog)
    assert (res.files, res.events) == (1, 3)
    assert commit_once(settings, catalog).files == 0  # pending is empty; file moved

    con = duckdb.connect()
    loaded = load_bronze(catalog, con)
    assert loaded.rows_loaded == 3
    assert load_bronze(catalog, con).rows_loaded == 0  # watermark: nothing new
    row = con.execute(
        "SELECT count(DISTINCT trace_id), sum(input_tokens), min(attributes IS NOT NULL) "
        "FROM raw.bronze_spans"
    ).fetchall()[0]
    assert row == (1, 812, True)


def test_rejects_bad_auth_and_gzip_bomb(env):
    _, _, client = env
    assert client.post("/v1/traces/batch", content=_batch([])).status_code == 401
    bomb = gzip.compress(b"0" * (21 * 1024 * 1024))
    resp = client.post(
        "/v1/traces/batch", content=bomb, headers={**AUTH, "content-encoding": "gzip"}
    )
    assert resp.status_code == 413


def test_committed_at_strictly_increases(env):
    settings, catalog, client = env
    from tracevault_ingest.committer import commit_once

    frozen = datetime(2026, 1, 1, tzinfo=UTC)
    stamps = []
    for _ in range(2):
        events = [e.model_dump(mode="json") for e in build_trace(frozen)]
        resp = client.post(
            "/v1/traces/batch",
            content=_batch(events),
            headers={**AUTH, "content-encoding": "gzip"},
        )
        assert resp.json()["accepted"] == 3
        stamps.append(commit_once(settings, catalog, now=frozen).committed_at)  # same clock
    first, second = stamps
    assert first is not None
    assert second == first + timedelta(microseconds=1)
