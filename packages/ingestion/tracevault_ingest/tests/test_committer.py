"""Committer: single instance, whole-file cycles, crash recovery (exactly-once into Bronze)."""

from __future__ import annotations

import dataclasses
import json
import threading
import time
from datetime import UTC, datetime

import pytest

from tracevault_ingest import committer as committer_module
from tracevault_ingest.cli import main as ingest_cli
from tracevault_ingest.committer import (
    CommitterLocked,
    CommitterMetrics,
    commit_drain,
    commit_once,
    committer_lock,
    run_service,
)
from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.bronze import IDENTIFIER, migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.storage import filesystem, list_complete_files
from tracevault_lakehouse.storage import move as storage_move
from tracevault_sdk.examples.hello_trace import build_trace

T0 = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def env(lite_env):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    return lite_env, catalog


def land(settings, traces: int = 1) -> None:
    """One landing file holding `traces` 3-span traces."""
    events = [e.model_dump(mode="json") for _ in range(traces) for e in build_trace(T0)]
    assert process_batch(json.dumps({"events": events}).encode(), settings).accepted == len(events)


def bronze_rows(catalog) -> int:
    return catalog.load_table(IDENTIFIER).scan().to_arrow().num_rows


def files(settings, sub: str) -> list[str]:
    fs, landing = filesystem(settings.landing_root)
    return list_complete_files(fs, f"{landing}/{sub}")


# ------------------------------------------------------------------ single instance


def test_second_committer_exits_while_the_first_holds_the_lock(env):
    settings, catalog = env
    land(settings)
    with committer_lock(settings), pytest.raises(CommitterLocked):
        commit_once(settings, catalog)
    assert bronze_rows(catalog) == 0


def test_cli_reports_a_held_lock_with_exit_code_2(env, capsys):
    settings, _ = env
    with committer_lock(settings):
        assert ingest_cli(["commit-drain"]) == 2
    assert "another committer" in capsys.readouterr().err


# ------------------------------------------------------------------ cycles


def test_cycles_take_whole_files_up_to_the_event_limit(env):
    settings, catalog = env
    for _ in range(3):
        land(settings)  # 3 files x 3 events
    small = dataclasses.replace(settings, max_events_per_cycle=5)

    results = commit_drain(small, catalog)

    assert [(r.files, r.events) for r in results] == [(1, 3), (1, 3), (1, 3)]
    assert bronze_rows(catalog) == 9


def test_an_oversized_file_still_commits_alone(env):
    settings, catalog = env
    land(settings, traces=4)  # 12 events > limit
    res = commit_once(dataclasses.replace(settings, max_events_per_cycle=5), catalog)
    assert (res.files, res.events) == (1, 12)


# ------------------------------------------------------------------ crash recovery


def crash_on_move(monkeypatch) -> None:
    def crash(*args, **kwargs):
        raise SystemExit("killed between the Iceberg append and the move")

    monkeypatch.setattr(committer_module, "move", crash)


def test_crash_after_append_before_move_is_recovered_without_duplicates(env, monkeypatch):
    settings, catalog = env
    land(settings)
    land(settings)
    with monkeypatch.context() as m:
        crash_on_move(m)
        with pytest.raises(SystemExit):
            commit_once(settings, catalog)
    assert bronze_rows(catalog) == 6  # the append happened...
    assert len(files(settings, "pending")) == 2  # ...but the files were never moved

    results = commit_drain(settings, catalog)  # restart

    assert bronze_rows(catalog) == 6  # nothing appended twice
    assert files(settings, "pending") == []
    assert len(files(settings, "processed")) == 2
    assert sum(r.recovered for r in results) == 2


def test_recovery_moves_committed_files_and_commits_new_ones(env, monkeypatch):
    settings, catalog = env
    land(settings)
    with monkeypatch.context() as m:
        crash_on_move(m)
        with pytest.raises(SystemExit):
            commit_once(settings, catalog)
    land(settings, traces=2)  # arrives while the committer is down

    res = commit_once(settings, catalog)

    assert res.recovered == 1
    assert (res.files, res.events) == (1, 6)
    assert bronze_rows(catalog) == 3 + 6


def test_a_partially_moved_cycle_is_also_recovered(env, monkeypatch):
    settings, catalog = env
    for _ in range(3):
        land(settings)
    real_move = storage_move
    calls = {"n": 0}

    def crash_after_first(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] > 1:
            raise SystemExit("killed mid-move")
        real_move(*args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(committer_module, "move", crash_after_first)
        with pytest.raises(SystemExit):
            commit_once(settings, catalog)

    assert commit_once(settings, catalog).recovered == 2
    assert bronze_rows(catalog) == 9
    assert files(settings, "pending") == []


# ------------------------------------------------------------------ service mode


def test_service_commits_continuously_and_exports_metrics(env):
    settings, catalog = env
    fast = dataclasses.replace(settings, commit_interval_s=0.05)
    metrics = CommitterMetrics()
    stop = threading.Event()
    worker = threading.Thread(target=run_service, args=(fast, catalog, stop, metrics))
    worker.start()
    try:
        land(settings)
        deadline = time.monotonic() + 10
        while files(settings, "pending") and time.monotonic() < deadline:
            time.sleep(0.05)
        land(settings)
        while files(settings, "pending") and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        stop.set()
        worker.join(10)
    assert not worker.is_alive()
    assert bronze_rows(catalog) == 6
    assert metrics.value("events_committed_total") == 6
    assert metrics.value("iceberg_commit_duration_seconds_count") >= 2
    assert metrics.value("committer_backlog_files") == 0


def test_service_refuses_to_start_when_another_committer_runs(env):
    settings, catalog = env
    with committer_lock(settings), pytest.raises(CommitterLocked):
        run_service(settings, catalog, threading.Event(), CommitterMetrics())


# ------------------------------------------------------------------ Full mode lock (Postgres)


@pytest.fixture
def pg_lock(lite_env, monkeypatch):
    """Full-mode settings with a test-only lock id: the committer container holds the real one."""
    monkeypatch.setattr(committer_module, "LOCK_ID", committer_module.LOCK_ID - 1)
    return dataclasses.replace(lite_env, mode="full")


@pytest.mark.full
def test_postgres_advisory_lock_admits_one_committer(pg_lock):
    full = pg_lock
    with committer_lock(full) as handle:
        handle.verify()
        with pytest.raises(CommitterLocked), committer_lock(full):
            pass
    with committer_lock(full):  # released on exit
        pass


@pytest.mark.full
def test_postgres_lock_loss_is_detected_before_the_next_commit(pg_lock):
    import psycopg

    full = pg_lock
    with committer_lock(full) as handle:
        with psycopg.connect(full.pg_dsn, autocommit=True) as admin:
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_locks "
                "WHERE locktype = 'advisory' AND objid = %s",
                (committer_module.LOCK_ID & 0xFFFFFFFF,),
            )
        with pytest.raises(CommitterLocked):
            handle.verify()
