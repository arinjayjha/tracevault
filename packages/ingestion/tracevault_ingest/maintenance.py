"""Lakehouse maintenance: retention, small-file compaction and snapshot expiry.

The lakehouse part runs under the committer lock, so it never races an append (Iceberg would
reject one of the two commits, or worse, a rewrite could drop rows appended meanwhile). The
Full-mode committer service holds that lock for life, so it calls `maintain_lakehouse` itself
every `maintenance_interval_s`; `run_maintenance` (Lite, ad hoc) takes the lock first.
The DuckDB raw mirror is a host-side file the service can't see and needs no committer lock:
`expire_mirror` trims it separately.

- Retention (default 30 days, by `start_time`): Bronze rows, landing/processed and DLQ files
  (by their dt= partition), and the DuckDB raw mirror. landing/pending is never touched: those
  files are not in Bronze yet. Silver/Gold are PII-redacted and kept.
  Deleting mirror rows may lower the loader's watermark (max committed_at), but it can't cause
  duplicates: every surviving mirror row is at or below the new watermark, and the rows above
  it were just deleted from Bronze with the same cutoff.
- Compaction: PyIceberg 0.12 has no rewrite-data-files action and its dynamic partition
  overwrite rejects day() transforms, so each day partition with many files is read and
  written back with `overwrite(filter = that day)` in one transaction. Rows keep their
  committed_at, so the incremental loader sees nothing new.
- Snapshot expiry (default > 7 days): metadata only (PyIceberg doesn't delete orphaned data
  files). The newest snapshot carrying the committer's watermark is always kept.
"""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import duckdb
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, BooleanExpression, GreaterThanOrEqual, LessThan, Reference
from pyiceberg.expressions.literals import literal
from pyiceberg.table import Table

from tracevault_ingest.committer import committer_lock
from tracevault_lakehouse.bronze import IDENTIFIER, WATERMARK_PROPERTY
from tracevault_lakehouse.loader import MIRROR
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import filesystem

log = logging.getLogger("tracevault.maintenance")
EPOCH_DAY = date(1970, 1, 1)


@dataclass(frozen=True)
class MaintenanceResult:
    bronze_rows_deleted: int
    compacted_partitions: int
    expired_snapshots: int
    landing_dirs_deleted: int
    dlq_dirs_deleted: int
    mirror_rows_deleted: int


def _day_filter(start: datetime, end: datetime) -> BooleanExpression:
    col = Reference("start_time")
    return And(
        GreaterThanOrEqual(term=col, value=literal(start.isoformat())),
        LessThan(term=col, value=literal(end.isoformat())),
    )


def _partition_days(table: Table) -> dict[date, tuple[int, int]]:
    """start_day partition -> (record_count, file_count) in the current snapshot."""
    if table.current_snapshot() is None:
        return {}
    out: dict[date, tuple[int, int]] = {}
    for row in table.inspect.partitions().to_pylist():
        day = row["partition"]["start_day"]
        if isinstance(day, int):  # day() transform value: days since epoch
            day = EPOCH_DAY + timedelta(days=day)
        out[day] = (row["record_count"], row["file_count"])
    return out


def _midnight(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=UTC)


def _expire_bronze(table: Table, cutoff: datetime) -> int:
    old = {d: n for d, (n, _) in _partition_days(table).items() if _midnight(d) < cutoff}
    if not old:
        return 0
    table.delete(LessThan(term=Reference("start_time"), value=literal(cutoff.isoformat())))
    return sum(old.values())


def _compact(table: Table, min_files: int) -> int:
    compacted = 0
    for day, (records, n_files) in sorted(_partition_days(table).items()):
        if n_files < min_files:
            continue
        flt = _day_filter(_midnight(day), _midnight(day + timedelta(days=1)))
        rows = table.scan(row_filter=flt).to_arrow()
        if rows.num_rows != records:  # metadata and data disagree: don't touch it
            log.error("partition %s: %d rows scanned, %d in metadata", day, rows.num_rows, records)
            continue
        table.overwrite(rows, overwrite_filter=flt)
        compacted += 1
        log.info("compacted %s: %d files -> fewer (%d rows)", day, n_files, records)
    return compacted


def _expire_snapshots(table: Table, older_than: datetime) -> int:
    snapshots = table.snapshots()
    keep = {s.snapshot_id for s in snapshots[-1:]}
    current = table.current_snapshot()
    if current is not None:
        keep.add(current.snapshot_id)
    with_watermark = [s for s in snapshots if s.summary and WATERMARK_PROPERTY in s.summary]
    if with_watermark:
        keep.add(max(with_watermark, key=lambda s: s.sequence_number or 0).snapshot_id)
    cutoff_ms = older_than.timestamp() * 1000
    expire = [
        s.snapshot_id for s in snapshots if s.timestamp_ms < cutoff_ms and s.snapshot_id not in keep
    ]
    if expire:
        table.maintenance.expire_snapshots().by_ids(expire).commit()
    return len(expire)


def _delete_old_dt_dirs(root_url: str, cutoff: date) -> int:
    fs, root = filesystem(root_url)
    if not fs.exists(root):
        return 0
    deleted = 0
    for entry in fs.ls(root, detail=False):
        name = entry.rstrip("/").rsplit("/", 1)[-1]
        if not name.startswith("dt="):
            continue
        try:
            day = date.fromisoformat(name[3:])
        except ValueError:
            continue
        if day < cutoff:
            fs.rm(entry, recursive=True)
            deleted += 1
    return deleted


def _expire_mirror(settings: Settings, cutoff: datetime) -> int:
    if not settings.duckdb_path.exists():
        return 0
    with duckdb.connect(str(settings.duckdb_path), config={"TimeZone": "UTC"}) as con:
        exists = con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'raw' AND table_name = 'bronze_spans'"
        ).fetchall()[0][0]
        if not exists:
            return 0
        n = con.execute(f"SELECT count(*) FROM {MIRROR} WHERE start_time < ?", [cutoff]).fetchall()
        con.execute(f"DELETE FROM {MIRROR} WHERE start_time < ?", [cutoff])
        return int(n[0][0])


def _cutoff(now: datetime, retention_days: int) -> datetime:
    return _midnight((now - timedelta(days=retention_days)).date())


def maintain_lakehouse(
    settings: Settings,
    table: Table,
    *,
    now: datetime | None = None,
    retention_days: int = 30,
    snapshot_max_age_days: int = 7,
    min_files_to_compact: int = 8,
) -> MaintenanceResult:
    """Bronze, landing/processed and DLQ. The caller must hold the committer lock."""
    now = now or datetime.now(UTC)
    cutoff = _cutoff(now, retention_days)
    deleted = _expire_bronze(table, cutoff)
    compacted = _compact(table, min_files_to_compact)
    expired = _expire_snapshots(table, now - timedelta(days=snapshot_max_age_days))
    landing_dirs = _delete_old_dt_dirs(f"{settings.landing_root}/processed", cutoff.date())
    dlq_dirs = _delete_old_dt_dirs(settings.dlq_root, cutoff.date())
    return MaintenanceResult(deleted, compacted, expired, landing_dirs, dlq_dirs, 0)


def expire_mirror(
    settings: Settings, *, now: datetime | None = None, retention_days: int = 30
) -> int:
    """Delete mirror rows past retention (same cutoff as Bronze). No committer lock needed."""
    return _expire_mirror(settings, _cutoff(now or datetime.now(UTC), retention_days))


def run_maintenance(
    settings: Settings,
    catalog: Catalog,
    *,
    now: datetime | None = None,
    retention_days: int = 30,
    snapshot_max_age_days: int = 7,
    min_files_to_compact: int = 8,
) -> MaintenanceResult:
    """Everything: the lakehouse under the committer lock, then the DuckDB mirror."""
    now = now or datetime.now(UTC)
    with committer_lock(settings):
        result = maintain_lakehouse(
            settings,
            catalog.load_table(IDENTIFIER),
            now=now,
            retention_days=retention_days,
            snapshot_max_age_days=snapshot_max_age_days,
            min_files_to_compact=min_files_to_compact,
        )
    mirror_rows = expire_mirror(settings, now=now, retention_days=retention_days)
    return dataclasses.replace(result, mirror_rows_deleted=mirror_rows)
