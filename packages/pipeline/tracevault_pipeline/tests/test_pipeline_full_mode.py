"""Full mode (needs `make up`): the committer *service* writes Bronze; Dagster observes it,
mirrors it, builds dbt and exports, and never commits itself."""

from __future__ import annotations

import json
import os
import random
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from dagster import AssetSelection, Definitions, define_asset_job
from tracevault_pipeline.definitions import bronze_raw_spans, build_definitions

from tracevault_lakehouse.bronze import IDENTIFIER
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import Settings, load_settings
from tracevault_sdk.transport import HttpTransport, RetryPolicy, TransportError
from tracevault_sim.generate import generate_day

pytestmark = pytest.mark.full

GATEWAY = "http://localhost:8000"
API_KEY = "dev-key"


@pytest.fixture(scope="module")
def dbt_target(tmp_path_factory) -> Iterator[Path]:
    target = tmp_path_factory.mktemp("dbt-target")
    old = os.environ.get("DBT_TARGET_PATH")
    os.environ["DBT_TARGET_PATH"] = str(target)
    yield target
    if old is None:
        os.environ.pop("DBT_TARGET_PATH", None)
    else:
        os.environ["DBT_TARGET_PATH"] = old


@pytest.fixture
def full_env(tmp_path, monkeypatch) -> Settings:
    monkeypatch.setenv("TRACEVAULT_MODE", "full")
    # The warehouse and the export are local files: keep them out of the repo's .data/.
    monkeypatch.setenv("TRACEVAULT_DUCKDB_PATH", str(tmp_path / "warehouse.duckdb"))
    monkeypatch.setenv("TRACEVAULT_EXPORT_DIR", str(tmp_path / "web"))
    return load_settings()


def _post(bodies: list[bytes]) -> int:
    policy, rng, accepted = RetryPolicy(), random.Random(0), 0
    transport = HttpTransport(GATEWAY, API_KEY)
    try:
        for body in bodies:
            attempt = 0
            while True:
                attempt += 1
                try:
                    accepted += int(transport.post_body(body).get("accepted", 0))
                    break
                except TransportError as exc:
                    if not exc.retryable or attempt > policy.max_retries:
                        raise
                    time.sleep(policy.delay(attempt, exc.retry_after, rng))
    finally:
        transport.close()
    return accepted


def _bronze_rows(settings: Settings) -> int:
    return get_catalog(settings).load_table(IDENTIFIER).scan().count()


def test_full_mode_refresh_mirrors_what_the_committer_service_wrote(full_env, dbt_target):
    before = _bronze_rows(full_env)
    day = generate_day(
        (datetime.now(UTC) - timedelta(days=1)).date(), traces_per_day=40, seed=f"dg-{uuid.uuid4()}"
    )
    accepted = _post([body for body, _ in day.deliveries])
    deadline = time.monotonic() + 180  # the committer container runs every 10 s
    while _bronze_rows(full_env) < before + accepted and time.monotonic() < deadline:
        time.sleep(3)
    bronze = _bronze_rows(full_env)
    assert bronze >= before + accepted

    observe = define_asset_job("observe_bronze", AssetSelection.all(include_sources=True))
    observed = (
        Definitions(assets=[bronze_raw_spans], jobs=[observe])
        .resolve_job_def("observe_bronze")
        .execute_in_process()
    )
    assert observed.success
    snapshot = get_catalog(full_env).load_table(IDENTIFIER).current_snapshot()
    assert snapshot is not None
    versions = [
        e.asset_observation_data.asset_observation.data_version
        for e in observed.get_asset_observation_events()
    ]
    assert versions == [str(snapshot.snapshot_id)]

    defs = build_definitions("full")
    result = defs.resolve_job_def("refresh").execute_in_process()
    assert result.success

    manifest = json.loads((Path(os.environ["TRACEVAULT_EXPORT_DIR"]) / "manifest.json").read_text())
    with duckdb.connect(str(full_env.duckdb_path), read_only=True) as con:
        mirror = con.execute(
            "SELECT count(*), count(DISTINCT event_id) FROM raw.bronze_spans"
        ).fetchone()
        silver = con.execute("SELECT count(*) FROM silver.stg_spans").fetchone()
        run = con.execute(
            "SELECT mode, simulated_spans, committed_events, mirror_rows_loaded "
            "FROM ops.pipeline_runs"
        ).fetchall()
        for view, entry in manifest["files"].items():
            assert con.execute(f"SELECT count(*) FROM {entry['table']}").fetchone() == (
                entry["rows"],
            ), view
    assert mirror is not None and silver is not None
    assert mirror[0] >= bronze  # the mirror holds all of Bronze (plus anything committed since)
    assert silver[0] == mirror[1]  # one Silver row per distinct event
    assert run == [("full", None, None, mirror[0])]  # no simulate / commit stages in Full mode

    maintenance = defs.resolve_job_def("maintenance").execute_in_process()
    assert maintenance.success
