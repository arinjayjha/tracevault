"""The pipeline's steps as plain functions. The CLI (`tracevault-pipeline run`) and the Dagster
assets both call these, so there is one implementation of each stage.

Every step returns a `Stage` (timing, rows in/out, details) that is recorded in
`ops.pipeline_stages` and rolled up into `ops.pipeline_runs` (see ops.py).
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
from pyiceberg.catalog import Catalog

from tracevault_ingest.committer import CommitterLocked, commit_drain
from tracevault_ingest.maintenance import expire_mirror, run_maintenance
from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.loader import load_bronze
from tracevault_lakehouse.settings import Settings
from tracevault_pipeline.paths import REPO_ROOT, dbt_project_dir, dbt_target_path
from tracevault_sim.cli import land_direct, write_labels
from tracevault_sim.generate import generate_day
from tracevault_sim.scenarios import DEFAULT_SEED, TRACES_PER_DAY

GOLD_TABLES = (
    "gold_kpis",
    "gold_traces_summary",
    "gold_trace_spans",
    "gold_hourly_metrics",
    "gold_tool_reliability",
    "gold_anomalies",
)

Log = Callable[[str], None]


@dataclass
class Stage:
    name: str
    started_at: datetime
    finished_at: datetime
    rows_in: int | None = None
    rows_out: int | None = None
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def seconds(self) -> float:
        return (self.finished_at - self.started_at).total_seconds()


def _now() -> datetime:
    return datetime.now(UTC)


def window(days: int, end: date | None = None) -> list[date]:
    """`days` complete UTC days ending at `end` (default: yesterday), oldest first."""
    last = end or (_now().date() - timedelta(days=1))
    return [last - timedelta(days=days - 1 - i) for i in range(days)]


def migrate_bronze(catalog: Catalog) -> Stage:
    t0 = _now()
    level = migrate(catalog)
    return Stage("migrate", t0, _now(), detail={"migration_level": level})


def simulate_landing(
    days: Sequence[date],
    *,
    traces_per_day: int = TRACES_PER_DAY,
    seed: str = DEFAULT_SEED,
    log: Log = print,
) -> Stage:
    """Generate and land one day at a time (direct path), so memory stays flat over 30 days."""
    t0 = _now()
    spans = accepted = traces = dlq = 0
    for d in days:
        day = generate_day(d, traces_per_day=traces_per_day, seed=seed)
        n = land_direct(day)
        write_labels(day)
        labels = day.labels
        spans += labels["spans"]
        traces += labels["traces"]
        dlq += labels["expected_dlq_records"]
        accepted += n
        if n != labels["expected_accepted"]:
            raise RuntimeError(f"{d}: accepted {n}, expected {labels['expected_accepted']}")
        log(f"{d}: {labels['traces']} traces, {labels['spans']} spans, {n} accepted")
    return Stage(
        "simulate",
        t0,
        _now(),
        rows_in=spans,
        rows_out=accepted,
        detail={
            "days": len(days),
            "first_day": days[0].isoformat() if days else None,
            "last_day": days[-1].isoformat() if days else None,
            "traces": traces,
            "dlq_records": dlq,
        },
    )


def commit_bronze(settings: Settings, catalog: Catalog) -> Stage:
    """Lite mode only: drain landing/pending into Bronze under the committer lock. In Full mode
    the committer service owns Bronze writes and the pipeline never commits."""
    t0 = _now()
    results = commit_drain(settings, catalog)
    events = sum(r.events for r in results)
    return Stage(
        "commit",
        t0,
        _now(),
        rows_in=events,
        rows_out=events,
        detail={
            "cycles": len(results),
            "files": sum(r.files for r in results),
            "recovered": sum(r.recovered for r in results),
        },
    )


def load_mirror(settings: Settings, catalog: Catalog, *, full: bool = False) -> Stage:
    t0 = _now()
    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(settings.duckdb_path), config={"TimeZone": "UTC"}) as con:
        res = load_bronze(catalog, con, full=full)
    return Stage(
        "load",
        t0,
        _now(),
        rows_in=res.rows_loaded,
        rows_out=res.rows_total,
        detail={"watermark_before": str(res.watermark_before) if res.watermark_before else None},
    )


def _count(con: duckdb.DuckDBPyConnection, table: str) -> int | None:
    schema, name = table.split(".")
    exists = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, name],
    ).fetchone()
    if not exists or not exists[0]:
        return None
    row = con.execute(f"SELECT count(*) FROM {table}").fetchone()
    return int(row[0]) if row else None


def warehouse_counts(db_path: Path) -> dict[str, int | None]:
    """Silver and Gold row counts (None for a table that doesn't exist yet)."""
    if not db_path.exists():
        empty: dict[str, int | None] = {"silver.stg_spans": None}
        return empty | {f"gold.{t}": None for t in GOLD_TABLES}
    with duckdb.connect(str(db_path), read_only=True) as con:
        tables = ["silver.stg_spans", *(f"gold.{t}" for t in GOLD_TABLES)]
        return {t: _count(con, t) for t in tables}


def dbt_stage(t0: datetime, db_path: Path, silver_before: int | None) -> Stage:
    """The `dbt` stage record, from the warehouse after a build."""
    after = warehouse_counts(db_path)
    silver_after = after["silver.stg_spans"] or 0
    gold = {k.removeprefix("gold."): v for k, v in after.items() if k.startswith("gold.")}
    return Stage(
        "dbt",
        t0,
        _now(),
        rows_in=None,
        rows_out=silver_after,
        detail={
            "silver_rows_added": silver_after - (silver_before or 0),
            "gold_rows": sum(v or 0 for v in gold.values()),
            "gold_tables": gold,
        },
    )


def dbt_env(db_path: Path) -> dict[str, str]:
    return {
        **os.environ,
        "TRACEVAULT_DUCKDB_PATH": str(db_path),
        "DBT_TARGET_PATH": str(dbt_target_path()),
    }


def run_dbt(args: Sequence[str], db_path: Path) -> None:
    project = dbt_project_dir()
    cmd = ["dbt", *args, "--project-dir", str(project), "--profiles-dir", str(project)]
    # cwd = repo root, absolute project dir: dbt-duckdb resolves seed paths against the cwd.
    subprocess.run(cmd, cwd=REPO_ROOT, env=dbt_env(db_path), check=True)


def dbt_build(db_path: Path) -> Stage:
    """The CLI path's dbt stage (Dagster runs the same commands through dagster-dbt)."""
    t0 = _now()
    silver_before = warehouse_counts(db_path)["silver.stg_spans"]
    run_dbt(["source", "freshness"], db_path)
    run_dbt(["build"], db_path)
    return dbt_stage(t0, db_path, silver_before)


def maintain(settings: Settings, catalog: Catalog, *, retention_days: int = 30) -> Stage:
    """Retention, compaction and snapshot expiry. When the committer service holds the lock
    (Full mode), it runs lakehouse maintenance itself, so only the local mirror is trimmed."""
    t0 = _now()
    try:
        m = run_maintenance(settings, catalog, retention_days=retention_days)
        detail: dict[str, Any] = {
            "bronze_rows_deleted": m.bronze_rows_deleted,
            "compacted_partitions": m.compacted_partitions,
            "expired_snapshots": m.expired_snapshots,
            "mirror_rows_deleted": m.mirror_rows_deleted,
        }
    except CommitterLocked:
        detail = {
            "committer_lock_held": True,
            "mirror_rows_deleted": expire_mirror(settings, retention_days=retention_days),
        }
    return Stage("maintenance", t0, _now(), detail=detail)
