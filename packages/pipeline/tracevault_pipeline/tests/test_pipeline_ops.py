"""ops.pipeline_stages -> ops.pipeline_runs roll-up."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import duckdb
from tracevault_pipeline import ops
from tracevault_pipeline.steps import Stage

T0 = datetime(2026, 3, 1, 5, tzinfo=UTC)


def _stage(name: str, start_s: int, seconds: int, rows_in=None, rows_out=None, **detail) -> Stage:
    start = T0 + timedelta(seconds=start_s)
    return Stage(name, start, start + timedelta(seconds=seconds), rows_in, rows_out, detail)


def test_run_row_rolls_up_the_stages(tmp_path):
    db = tmp_path / "w.duckdb"
    for s in [
        _stage("migrate", 0, 1),
        _stage("simulate", 1, 10, 1000, 1030, dlq_records=12),
        _stage("commit", 11, 2, 1030, 1030),
        _stage("load", 13, 1, 1030, 1030),
        _stage("dbt", 14, 20, None, 1000, silver_rows_added=1000, gold_rows=2500),
    ]:
        ops.record_stage(db, "r1", s)
    ops.record_stage(db, "other-run", _stage("load", 0, 1, 5, 5))

    run = ops.finalize_run(db, "r1", "lite")

    assert run["started_at"] == T0
    assert run["simulated_spans"] == 1000
    assert run["accepted_events"] == 1030
    assert run["dlq_records"] == 12
    assert run["committed_events"] == 1030
    assert run["mirror_rows_loaded"] == 1030
    assert run["silver_rows_added"] == 1000
    assert run["bronze_duplicates_removed"] == 30
    assert run["gold_rows"] == 2500
    assert [s["stage"] for s in json.loads(run["stages"])] == [
        "migrate",
        "simulate",
        "commit",
        "load",
        "dbt",
    ]
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute("SELECT run_id, status FROM ops.pipeline_runs").fetchall() == [
            ("r1", "SUCCESS")
        ]


def test_rerecording_a_stage_or_run_replaces_it(tmp_path):
    db = tmp_path / "w.duckdb"
    ops.record_stage(db, "r1", _stage("load", 0, 1, 10, 10))
    ops.record_stage(db, "r1", _stage("load", 0, 1, 20, 20))
    ops.finalize_run(db, "r1", "full")
    run = ops.finalize_run(db, "r1", "full")

    assert run["mirror_rows_loaded"] == 20
    assert run["simulated_spans"] is None and run["bronze_duplicates_removed"] is None
    with duckdb.connect(str(db), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM ops.pipeline_runs").fetchone() == (1,)
        assert con.execute("SELECT count(*) FROM ops.pipeline_stages").fetchone() == (1,)
