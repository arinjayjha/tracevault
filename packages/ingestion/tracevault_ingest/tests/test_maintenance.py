"""Maintenance: retention (Bronze, landing, DLQ, mirror), compaction, snapshot expiry."""

from __future__ import annotations

import dataclasses
import json
import threading
import time
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from tracevault_ingest.cli import main as ingest_cli
from tracevault_ingest.committer import (
    CommitterLocked,
    CommitterMetrics,
    commit_drain,
    commit_once,
    committer_lock,
    run_service,
)
from tracevault_ingest.maintenance import run_maintenance
from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.bronze import IDENTIFIER, WATERMARK_PROPERTY, migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.loader import load_bronze
from tracevault_lakehouse.storage import filesystem, list_complete_files
from tracevault_sdk.examples.hello_trace import build_trace

NOW = datetime(2026, 3, 1, 12, tzinfo=UTC)
OLD = NOW - timedelta(days=40)  # beyond 30-day retention
RECENT = NOW - timedelta(days=2)


@pytest.fixture
def env(lite_env):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    return lite_env, catalog


def land(settings, at: datetime, *, bad: bool = False) -> None:
    events = [e.model_dump(mode="json") for e in build_trace(at)]
    if bad:
        events.append({"nope": 1})
    process_batch(json.dumps({"events": events}).encode(), settings, now=at)


def table(catalog):
    return catalog.load_table(IDENTIFIER)


def event_ids(catalog) -> list[str]:
    return sorted(table(catalog).scan().to_arrow().column("event_id").to_pylist())


def data_files(catalog) -> int:
    return table(catalog).inspect.data_files().num_rows


def files(root_url: str, sub: str = "") -> list[str]:
    fs, root = filesystem(root_url)
    return list_complete_files(fs, f"{root}/{sub}" if sub else root)


def mirror(settings) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(settings.duckdb_path), config={"TimeZone": "UTC"})


# ------------------------------------------------------------------ retention


def test_retention_drops_data_older_than_30_days_everywhere(env):
    settings, catalog = env
    land(settings, OLD, bad=True)
    land(settings, RECENT, bad=True)
    commit_drain(settings, catalog)
    with mirror(settings) as con:
        load_bronze(catalog, con)

    result = run_maintenance(settings, catalog, now=NOW)

    assert result.bronze_rows_deleted == 3
    rows = table(catalog).scan().to_arrow()
    assert rows.num_rows == 3
    assert min(rows.column("start_time").to_pylist()) >= NOW - timedelta(days=30)
    assert [p.split("/dt=")[1][:10] for p in files(settings.landing_root, "processed")] == [
        RECENT.date().isoformat()
    ]
    assert [p.split("/dt=")[1][:10] for p in files(settings.dlq_root)] == [
        RECENT.date().isoformat()
    ]
    with mirror(settings) as con:
        assert con.execute("SELECT count(*) FROM raw.bronze_spans").fetchall()[0][0] == 3


def test_mirror_retention_never_makes_the_loader_reload_rows(env):
    """Regression guard: retention deletes the row holding max(committed_at)."""
    settings, catalog = env
    land(settings, RECENT)
    commit_drain(settings, catalog)
    land(settings, OLD)  # a late-arriving old trace: newest committed_at, oldest start_time
    commit_drain(settings, catalog)
    with mirror(settings) as con:
        load_bronze(catalog, con)

    run_maintenance(settings, catalog, now=NOW)  # deletes the row holding max(committed_at)

    with mirror(settings) as con:
        assert load_bronze(catalog, con).rows_loaded == 0
        assert con.execute("SELECT count(*) FROM raw.bronze_spans").fetchall()[0][0] == 3


def test_pending_landing_files_are_never_deleted(env):
    settings, catalog = env
    land(settings, OLD)  # old, but not committed yet
    run_maintenance(settings, catalog, now=NOW)
    assert len(files(settings.landing_root, "pending")) == 1


# ------------------------------------------------------------------ compaction


def test_small_files_in_a_partition_are_compacted_without_changing_data(env):
    settings, catalog = env
    for i in range(6):
        land(settings, RECENT + timedelta(minutes=i))
        commit_once(settings, catalog)
    before_ids = event_ids(catalog)
    assert data_files(catalog) == 6
    with mirror(settings) as con:
        load_bronze(catalog, con)

    result = run_maintenance(settings, catalog, now=NOW, min_files_to_compact=5)

    assert result.compacted_partitions == 1
    assert data_files(catalog) == 1
    assert event_ids(catalog) == before_ids
    with mirror(settings) as con:  # rewritten rows keep committed_at: nothing to reload
        assert load_bronze(catalog, con).rows_loaded == 0


def test_partitions_below_the_threshold_are_left_alone(env):
    settings, catalog = env
    for i in range(2):
        land(settings, RECENT + timedelta(minutes=i))
        commit_once(settings, catalog)
    assert (
        run_maintenance(settings, catalog, now=NOW, min_files_to_compact=5).compacted_partitions
        == 0
    )
    assert data_files(catalog) == 2


# ------------------------------------------------------------------ snapshot expiry


def test_old_snapshots_expire_but_the_watermark_survives(env):
    settings, catalog = env
    for i in range(3):
        land(settings, RECENT + timedelta(minutes=i))
        commit_once(settings, catalog)
    last = commit_once(settings, catalog)  # nothing pending: no new snapshot
    assert last.files == 0
    watermark_before = max(
        s.summary[WATERMARK_PROPERTY]
        for s in table(catalog).snapshots()
        if s.summary and WATERMARK_PROPERTY in s.summary
    )

    future = datetime.now(UTC) + timedelta(days=8)
    result = run_maintenance(settings, catalog, now=future, retention_days=3650)

    snaps = table(catalog).snapshots()
    assert result.expired_snapshots >= 2
    assert any(s.summary and s.summary.get(WATERMARK_PROPERTY) == watermark_before for s in snaps)
    land(settings, RECENT)
    after = commit_once(settings, catalog).committed_at
    assert after is not None and after > datetime.fromisoformat(watermark_before)


# ------------------------------------------------------------------ safety


def test_maintenance_waits_for_the_committer_lock(env):
    settings, catalog = env
    with committer_lock(settings), pytest.raises(CommitterLocked):
        run_maintenance(settings, catalog, now=NOW)


# ------------------------------------------------------------------ Full mode: the service does it


def test_the_committer_service_runs_maintenance_while_it_holds_the_lock(env):
    """The service holds the lock for life, so it must run lakehouse maintenance itself."""
    settings, catalog = env
    now = datetime.now(UTC)
    land(settings, now - timedelta(days=40))
    land(settings, now - timedelta(days=2))
    svc = dataclasses.replace(settings, commit_interval_s=0.05, maintenance_interval_s=3600)
    metrics, stop = CommitterMetrics(), threading.Event()
    worker = threading.Thread(target=run_service, args=(svc, catalog, stop, metrics))
    worker.start()
    try:
        deadline = time.monotonic() + 15
        while metrics.value("maintenance_runs_total") < 1 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        stop.set()
        worker.join(10)
    assert metrics.value("maintenance_runs_total") == 1  # once per interval, not every cycle
    rows = table(catalog).scan().to_arrow()
    assert rows.num_rows == 3  # the 40-day-old trace was committed, then expired
    assert min(rows.column("start_time").to_pylist()) >= now - timedelta(days=30)


def test_cli_maintain_trims_the_mirror_when_the_service_holds_the_lock(env, capsys):
    settings, catalog = env
    land(settings, datetime.now(UTC) - timedelta(days=40))
    commit_drain(settings, catalog)
    with mirror(settings) as con:
        load_bronze(catalog, con)

    with committer_lock(settings):  # stands in for the committer container
        assert ingest_cli(["maintain"]) == 0

    out = capsys.readouterr().out
    assert "committer service" in out and "mirror rows deleted: 3" in out
    with mirror(settings) as con:
        assert con.execute("SELECT count(*) FROM raw.bronze_spans").fetchall()[0][0] == 0
    assert table(catalog).scan().to_arrow().num_rows == 3  # Bronze is the service's job
