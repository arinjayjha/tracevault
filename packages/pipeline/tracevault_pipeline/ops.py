"""Pipeline observability tables in the DuckDB warehouse (plan §6, "ops_pipeline_runs").

ops.pipeline_stages  one row per stage of a run, written as each stage finishes;
ops.pipeline_runs    one row per run, rolled up from its stages (exported as `pipeline_runs`
                     for the dashboard's Pipeline Health panel).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from tracevault_pipeline.steps import Stage

_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_stages (
    run_id      VARCHAR NOT NULL,
    stage       VARCHAR NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    seconds     DOUBLE NOT NULL,
    rows_in     BIGINT,
    rows_out    BIGINT,
    detail      VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id                    VARCHAR NOT NULL,
    mode                      VARCHAR NOT NULL,
    status                    VARCHAR NOT NULL,
    started_at                TIMESTAMPTZ NOT NULL,
    finished_at               TIMESTAMPTZ NOT NULL,
    duration_s                DOUBLE NOT NULL,
    simulated_spans           BIGINT,
    accepted_events           BIGINT,
    dlq_records               BIGINT,
    committed_events          BIGINT,
    mirror_rows_loaded        BIGINT,
    silver_rows_added         BIGINT,
    bronze_duplicates_removed BIGINT,
    gold_rows                 BIGINT,
    stages                    VARCHAR NOT NULL
);
"""


def _connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path), config={"TimeZone": "UTC"})
    con.execute(_DDL)
    return con


def record_stage(db_path: Path, run_id: str, stage: Stage) -> None:
    with _connect(db_path) as con:
        con.execute(
            "DELETE FROM ops.pipeline_stages WHERE run_id = ? AND stage = ?", [run_id, stage.name]
        )
        con.execute(
            "INSERT INTO ops.pipeline_stages VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                stage.name,
                stage.started_at,
                stage.finished_at,
                stage.seconds,
                stage.rows_in,
                stage.rows_out,
                json.dumps(stage.detail, sort_keys=True, default=str),
            ],
        )


def finalize_run(db_path: Path, run_id: str, mode: str) -> dict[str, Any]:
    """Roll the run's stages up into one ops.pipeline_runs row (replacing any earlier one)."""
    with _connect(db_path) as con:
        rows = con.execute(
            "SELECT stage, started_at, finished_at, seconds, rows_in, rows_out, detail "
            "FROM ops.pipeline_stages WHERE run_id = ? ORDER BY started_at",
            [run_id],
        ).fetchall()
        if not rows:
            raise RuntimeError(f"run {run_id} recorded no stages")
        stages = {
            r[0]: {"rows_in": r[4], "rows_out": r[5], "detail": json.loads(r[6])} for r in rows
        }

        def get(stage: str, key: str) -> Any:
            s = stages.get(stage)
            if s is None:
                return None
            return s[key] if key in s else s["detail"].get(key)

        loaded = get("load", "rows_in")
        silver_added = get("dbt", "silver_rows_added")
        started = min(r[1] for r in rows)
        finished = max(max(r[2] for r in rows), datetime.now(UTC))
        run = {
            "run_id": run_id,
            "mode": mode,
            "status": "SUCCESS",
            "started_at": started,
            "finished_at": finished,
            "duration_s": (finished - started).total_seconds(),
            "simulated_spans": get("simulate", "rows_in"),
            "accepted_events": get("simulate", "rows_out"),
            "dlq_records": get("simulate", "dlq_records"),
            "committed_events": get("commit", "rows_out"),
            "mirror_rows_loaded": loaded,
            "silver_rows_added": silver_added,
            # Rows the mirror took in that Silver did not keep: re-sent duplicates (and copies of
            # events Silver already had).
            "bronze_duplicates_removed": (
                loaded - silver_added if loaded is not None and silver_added is not None else None
            ),
            "gold_rows": get("dbt", "gold_rows"),
            "stages": json.dumps(
                [
                    {"stage": r[0], "seconds": round(r[3], 3), "rows_in": r[4], "rows_out": r[5]}
                    for r in rows
                ]
            ),
        }
        con.execute("DELETE FROM ops.pipeline_runs WHERE run_id = ?", [run_id])
        cols = ", ".join(run)
        con.execute(
            f"INSERT INTO ops.pipeline_runs ({cols}) VALUES ({', '.join('?' for _ in run)})",
            list(run.values()),
        )
    return run
