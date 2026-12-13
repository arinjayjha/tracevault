"""Operator commands: replay-dlq (inspect / export / submit), backfill, maintain."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from pyiceberg.expressions import AlwaysTrue

from tracevault_ingest.cli import main as cli
from tracevault_ingest.committer import commit_drain
from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.bronze import IDENTIFIER, migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.storage import filesystem, list_complete_files
from tracevault_sdk.examples.hello_trace import build_trace

T0 = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def env(lite_env):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    return lite_env, catalog


def events(n_traces: int = 1) -> list[dict]:
    return [e.model_dump(mode="json") for _ in range(n_traces) for e in build_trace(T0)]


def submit(settings, batch: list) -> None:
    process_batch(json.dumps({"events": batch}).encode(), settings)


def bronze_rows(catalog) -> int:
    return catalog.load_table(IDENTIFIER).scan().to_arrow().num_rows


def pending(settings) -> list[str]:
    fs, landing = filesystem(settings.landing_root)
    return list_complete_files(fs, f"{landing}/pending")


# ------------------------------------------------------------------ replay-dlq


def make_dlq(settings) -> None:
    good = events(2)
    broken = [dict(e, input_tokens="lots") for e in good[:2]]  # fixable
    submit(settings, [*good[2:], *broken])
    process_batch(b"<html>502</html>", settings)  # unparseable body: not replayable as events


def test_inspect_summarizes_dlq_errors(env, capsys):
    settings, _ = env
    make_dlq(settings)
    assert cli(["replay-dlq", "inspect"]) == 0
    out = capsys.readouterr().out
    assert "3 DLQ records" in out
    assert "input_tokens: int_parsing" in out
    assert "unparseable batch" in out


def test_export_fix_and_submit_round_trip(env, tmp_path, capsys):
    settings, _ = env
    make_dlq(settings)
    exported = tmp_path / "dlq.jsonl"

    assert cli(["replay-dlq", "export", "--out", str(exported)]) == 0
    lines = [json.loads(line) for line in exported.read_text().splitlines()]
    assert len(lines) == 2  # the two broken events; the HTML body has no event to replay
    for line in lines:
        line["event"]["input_tokens"] = 100  # the operator's fix
    exported.write_text("".join(json.dumps(line) + "\n" for line in lines))
    before = len(pending(settings))

    assert cli(["replay-dlq", "submit", str(exported)]) == 0
    assert "accepted 2, rejected 0" in capsys.readouterr().out
    assert len(pending(settings)) == before + 1


def test_submitting_unfixed_events_sends_them_back_to_the_dlq(env, tmp_path, capsys):
    settings, _ = env
    make_dlq(settings)
    exported = tmp_path / "dlq.jsonl"
    cli(["replay-dlq", "export", "--out", str(exported)])

    assert cli(["replay-dlq", "submit", str(exported)]) == 0
    assert "accepted 0, rejected 2" in capsys.readouterr().out


# ------------------------------------------------------------------ backfill


def test_backfill_recommits_processed_files_missing_from_bronze(env, capsys):
    settings, catalog = env
    submit(settings, events(1))
    submit(settings, events(2))
    commit_drain(settings, catalog)
    catalog.load_table(IDENTIFIER).delete(AlwaysTrue())  # Bronze lost its rows
    assert bronze_rows(catalog) == 0

    assert cli(["backfill"]) == 0
    assert bronze_rows(catalog) == 9
    assert pending(settings) == []

    assert cli(["backfill"]) == 0  # idempotent: everything is in Bronze now
    assert bronze_rows(catalog) == 9
    assert "nothing to backfill" in capsys.readouterr().out


def test_backfill_can_be_limited_to_dates(env):
    settings, catalog = env
    submit(settings, events(1))
    commit_drain(settings, catalog)
    catalog.load_table(IDENTIFIER).delete(AlwaysTrue())

    assert cli(["backfill", "--dt", "1999-01-01"]) == 0
    assert bronze_rows(catalog) == 0


# ------------------------------------------------------------------ maintain


def test_maintain_runs_and_reports(env, capsys):
    settings, catalog = env
    submit(settings, events(1))
    commit_drain(settings, catalog)
    assert cli(["maintain"]) == 0
    out = capsys.readouterr().out
    assert "bronze rows deleted" in out and "snapshots expired" in out
