"""Gateway hardening: auth, limits, backpressure (429), storage failures (503), health, metrics."""

from __future__ import annotations

import dataclasses
import gzip
import json
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from tracevault_ingest.app import create_app
from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz
from tracevault_sdk.examples.hello_trace import build_trace

GZIP = {"content-encoding": "gzip"}


def auth(key: str = "dev-key") -> dict[str, str]:
    return {"authorization": f"Bearer {key}"}


def batch(events) -> bytes:
    return gzip.compress(json.dumps({"events": events}).encode())


def good_events() -> list[dict]:
    return [e.model_dump(mode="json") for e in build_trace(datetime(2026, 1, 1, tzinfo=UTC))]


def send(client: TestClient, headers: dict[str, str]) -> int:
    return client.post(
        "/v1/traces/batch", content=batch(good_events()), headers=headers
    ).status_code


def dlq_records(settings) -> list[dict]:
    fs, root = filesystem(settings.dlq_root)
    return [r for p in list_complete_files(fs, root) for r in read_jsonl_gz(fs, p)]


@pytest.fixture
def settings(lite_env):
    migrate(get_catalog(lite_env))
    return lite_env


def client_for(settings, **overrides) -> TestClient:
    return TestClient(create_app(dataclasses.replace(settings, **overrides)))


def metric(client: TestClient, name: str) -> float:
    for line in client.get("/metrics").text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    raise AssertionError(f"metric {name} not exported")


# ------------------------------------------------------------------ auth


def test_missing_or_wrong_key_is_401(settings):
    client = client_for(settings)
    assert client.post("/v1/traces/batch", content=batch([])).status_code == 401
    assert (
        client.post("/v1/traces/batch", content=batch([]), headers=auth("nope")).status_code == 401
    )


def test_named_keys_record_the_key_name_never_the_secret(settings, monkeypatch):
    monkeypatch.setenv("TRACEVAULT_API_KEYS", "ci:s3cret-ci-key,laptop:other-key")
    client = client_for(settings)
    bad = dict(good_events()[0], trace_id="zzz")
    resp = client.post(
        "/v1/traces/batch", content=batch([bad]), headers={**auth("s3cret-ci-key"), **GZIP}
    )

    assert resp.status_code == 202
    (record,) = dlq_records(settings)
    assert record["api_key_id"] == "ci"
    assert "s3cret-ci-key" not in json.dumps(record)


def test_source_ip_is_stored_only_as_a_salted_hash(settings, monkeypatch):
    hashes = []
    for salt in ("salt-one", "salt-two"):
        monkeypatch.setenv("TRACEVAULT_IP_HASH_SALT", salt)
        client = client_for(settings)
        client.post("/v1/traces/batch", content=b"{nope", headers=auth())
    for record in dlq_records(settings):
        assert "testclient" not in json.dumps(record)
        hashes.append(record["source_ip_hash"])
    assert len(hashes) == 2 and hashes[0] != hashes[1] and all(len(h) == 64 for h in hashes)


# ------------------------------------------------------------------ limits


def test_oversized_compressed_body_is_413(settings):
    client = client_for(settings)
    body = b"x" * (5 * 1024 * 1024 + 1)
    assert client.post("/v1/traces/batch", content=body, headers=auth()).status_code == 413


def test_gzip_bomb_is_413(settings):
    client = client_for(settings)
    bomb = gzip.compress(b"0" * (21 * 1024 * 1024))
    resp = client.post("/v1/traces/batch", content=bomb, headers={**auth(), **GZIP})
    assert resp.status_code == 413


def test_invalid_gzip_is_400(settings):
    client = client_for(settings)
    resp = client.post("/v1/traces/batch", content=b"not gzip", headers={**auth(), **GZIP})
    assert resp.status_code == 400


def test_too_many_events_is_one_dlq_record(settings):
    client = client_for(settings)
    events = good_events() * 400  # 1,200 > 1,000
    resp = client.post("/v1/traces/batch", content=batch(events), headers={**auth(), **GZIP})
    assert resp.status_code == 202
    assert resp.json()["accepted"] == 0
    assert len(dlq_records(settings)) == 1


# ------------------------------------------------------------------ backpressure


def test_backlog_over_file_threshold_returns_429_with_retry_after(settings):
    client = client_for(settings, backpressure_max_files=2, backpressure_cache_s=0)
    headers = {**auth(), **GZIP}
    for _ in range(2):
        assert (
            client.post(
                "/v1/traces/batch", content=batch(good_events()), headers=headers
            ).status_code
            == 202
        )

    resp = client.post("/v1/traces/batch", content=batch(good_events()), headers=headers)
    assert resp.status_code == 429
    assert int(resp.headers["retry-after"]) > 0
    assert metric(client, "backpressure_rejections_total") == 1

    from tracevault_ingest.committer import commit_drain

    commit_drain(settings, get_catalog(settings))  # committer catches up
    assert send(client, headers) == 202


def test_backlog_over_age_threshold_returns_429(settings):
    client = client_for(settings, backpressure_max_age_s=0, backpressure_cache_s=0)
    headers = {**auth(), **GZIP}
    assert send(client, headers) == 202
    assert send(client, headers) == 429


def test_backlog_check_is_cached(settings):
    client = client_for(settings, backpressure_max_files=1, backpressure_cache_s=3600)
    headers = {**auth(), **GZIP}
    # first request primes the cache with an empty backlog; the next ones reuse it
    for _ in range(3):
        assert (
            client.post(
                "/v1/traces/batch", content=batch(good_events()), headers=headers
            ).status_code
            == 202
        )


# ------------------------------------------------------------------ storage failure


def test_landing_write_failure_is_503_and_nothing_is_counted(settings, monkeypatch):
    def broken(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr("tracevault_ingest.processing.write_jsonl_gz", broken)
    client = client_for(settings)
    resp = client.post("/v1/traces/batch", content=batch(good_events()), headers={**auth(), **GZIP})

    assert resp.status_code == 503
    assert "retry-after" in resp.headers
    assert metric(client, "events_accepted_total") == 0


# ------------------------------------------------------------------ health + metrics


def test_health_checks_catalog_and_object_store(settings):
    resp = client_for(settings).get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["checks"] == {"object_store": "ok", "catalog": "ok"}


def test_health_is_503_when_the_catalog_is_down(settings, monkeypatch):
    def down(_settings):
        raise ConnectionError("catalog unreachable")

    monkeypatch.setattr("tracevault_ingest.app.get_catalog", down)
    resp = client_for(settings).get("/health")
    assert resp.status_code == 503
    assert resp.json()["checks"]["object_store"] == "ok"
    assert "unreachable" in resp.json()["checks"]["catalog"]


def test_metrics_count_accepted_rejected_and_dlq(settings):
    client = client_for(settings)
    events = [*good_events(), dict(good_events()[0], trace_id="bad")]
    client.post("/v1/traces/batch", content=batch(events), headers={**auth(), **GZIP})
    client.post("/v1/traces/batch", content=b"{nope", headers=auth())

    assert metric(client, "events_accepted_total") == 3
    assert metric(client, "events_rejected_total") == 1
    assert metric(client, "dlq_records_total") == 2  # one bad event + one unparseable body


def test_two_apps_in_one_process_have_independent_metrics(settings):
    a, b = client_for(settings), client_for(settings)
    a.post("/v1/traces/batch", content=batch(good_events()), headers={**auth(), **GZIP})
    assert metric(a, "events_accepted_total") == 3
    assert metric(b, "events_accepted_total") == 0
