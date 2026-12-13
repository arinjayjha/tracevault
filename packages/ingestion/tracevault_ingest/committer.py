"""The single committer: landing/pending -> one Iceberg append per cycle -> landing/processed.

Design (docs/project-plan.md §2):
- Exactly one instance: a file lock (Lite) or a Postgres advisory lock (Full). Two concurrent
  appends would conflict or duplicate data. The lock is re-verified before every append, so a
  committer whose Postgres session died stops instead of racing a successor.
- Tracks *files*, not a filename watermark: concurrent uploads finish out of order.
- Takes whole files, oldest first, up to max_events_per_cycle, in ONE append per cycle.
- committed_at = max(now, last_committed_at + 1us), persisted in the snapshot summary, so the
  Bronze loader's `committed_at > watermark` can never skip a row.
- Crash recovery (exactly-once into Bronze): every run starts by checking which pending files
  are already in Bronze (by `landing_file`). Those were appended by a run that died before
  moving them, so they are only moved, never appended again.

Memory: PyIceberg 0.12 can't stream a RecordBatchReader into a partitioned table, so a cycle is
held in memory, but as compact Arrow data built file by file (never as one big list of dicts).
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import fsspec
import pyarrow as pa
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import In, Reference
from pyiceberg.expressions.literals import literal
from pyiceberg.table import Table

from tracevault_lakehouse.bronze import IDENTIFIER, WATERMARK_PROPERTY, arrow_schema
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, move, read_jsonl_gz

log = logging.getLogger("tracevault.committer")

_TIMESTAMP_COLUMNS = ("start_time", "end_time", "ingested_at", "committed_at")
# Postgres advisory lock key: a stable 63-bit number derived from a name.
LOCK_ID = int.from_bytes(hashlib.sha256(b"tracevault-committer").digest()[:8], "big") >> 1
_RECOVERY_CHUNK = 500  # landing_file values per Iceberg IN-filter scan


class CommitterLocked(RuntimeError):
    pass


@dataclass(frozen=True)
class CommitResult:
    files: int
    events: int
    committed_at: datetime | None
    recovered: int = 0  # pending files found already committed (crash recovery) and moved


# ---------------------------------------------------------------------------- locking


class LockHandle:
    """Held for a committer's lifetime. `verify()` raises CommitterLocked if it was lost."""

    def verify(self) -> None:
        return None


class _PostgresLock(LockHandle):
    def __init__(self, conn: Any) -> None:
        self._conn = conn

    def verify(self) -> None:
        try:
            row = self._conn.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' "
                "AND pid = pg_backend_pid() AND granted "
                "AND (classid::bigint << 32 | objid::bigint) = %s",
                (LOCK_ID,),
            ).fetchone()
        except Exception as exc:
            raise CommitterLocked(f"lost the committer lock: {exc}") from exc
        if not row or row[0] == 0:
            raise CommitterLocked("lost the committer lock")


@contextmanager
def committer_lock(settings: Settings) -> Iterator[LockHandle]:
    if settings.lite:
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        with open(settings.data_dir / "committer.lock", "w") as fh:
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise CommitterLocked("another committer holds the lock") from exc
            yield LockHandle()
        return

    import psycopg  # Full mode only

    with psycopg.connect(settings.pg_dsn, autocommit=True, connect_timeout=5) as conn:
        row = conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,)).fetchone()
        if not row or not row[0]:
            raise CommitterLocked("another committer holds the Postgres advisory lock")
        try:
            yield _PostgresLock(conn)
        finally:
            with contextlib.suppress(Exception):  # closing the connection releases it too
                conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_ID,))


# ---------------------------------------------------------------------------- metrics


class CommitterMetrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.backlog_files = Gauge(
            "committer_backlog_files",
            "Complete files waiting in landing/pending",
            registry=self.registry,
        )
        self.commit_duration = Histogram(
            "iceberg_commit_duration_seconds",
            "Duration of one Iceberg append (one cycle)",
            buckets=(0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120),
            registry=self.registry,
        )
        self.events_committed = Counter(
            "events_committed", "Events appended to Bronze", registry=self.registry
        )
        self.recovered_files = Counter(
            "recovered_files",
            "Pending files found already committed and moved",
            registry=self.registry,
        )
        self.maintenance_runs = Counter(
            "maintenance_runs", "Lakehouse maintenance runs by the service", registry=self.registry
        )

    def value(self, name: str) -> float:
        got = self.registry.get_sample_value(name)
        return 0.0 if got is None else got


# ---------------------------------------------------------------------------- one cycle


def _last_committed_at(table: Table) -> str | None:
    """Watermark from the newest snapshot that carries it. Maintenance snapshots (deletes,
    compaction, expiry) don't, so we can't just read the current snapshot."""
    for snap in sorted(table.snapshots(), key=lambda s: s.sequence_number or 0, reverse=True):
        if snap.summary is not None and WATERMARK_PROPERTY in snap.summary:
            return snap.summary[WATERMARK_PROPERTY]
    return None


def _next_committed_at(last: str | None, now: datetime) -> datetime:
    if last is None:
        return now
    return max(now, datetime.fromisoformat(last) + timedelta(microseconds=1))


def _to_row(record: dict[str, Any], landing_file: str, committed_at: datetime) -> dict[str, Any]:
    row = dict(record)
    row["landing_file"] = landing_file
    row["committed_at"] = committed_at
    for col in _TIMESTAMP_COLUMNS:
        if isinstance(row.get(col), str):
            row[col] = datetime.fromisoformat(row[col])
    row["attributes"] = list((row.get("attributes") or {}).items())
    return row


def committed_landing_files(table: Table, rel_paths: list[str]) -> set[str]:
    """Which of these landing files already have rows in Bronze."""
    if not rel_paths or table.current_snapshot() is None:
        return set()
    found: set[str] = set()
    for i in range(0, len(rel_paths), _RECOVERY_CHUNK):
        chunk = rel_paths[i : i + _RECOVERY_CHUNK]
        scan = table.scan(
            row_filter=In(term=Reference("landing_file"), values={literal(v) for v in chunk}),
            selected_fields=("landing_file",),
        )
        found.update(scan.to_arrow().column("landing_file").unique().to_pylist())
    return found


@dataclass(frozen=True)
class _Roots:
    fs: fsspec.AbstractFileSystem
    pending: str
    processed: str

    def rel(self, path: str) -> str:
        return path[len(self.pending) + 1 :]


def _roots(settings: Settings) -> _Roots:
    fs, landing = filesystem(settings.landing_root)
    return _Roots(fs, f"{landing}/pending", f"{landing}/processed")


def _move_to_processed(roots: _Roots, path: str) -> None:
    move(roots.fs, path, roots.processed + path[len(roots.pending) :])


def _recover(roots: _Roots, table: Table, metrics: CommitterMetrics | None) -> int:
    pending = list_complete_files(roots.fs, roots.pending)
    done = committed_landing_files(table, [roots.rel(p) for p in pending])
    moved = 0
    for path in pending:
        if roots.rel(path) in done:
            _move_to_processed(roots, path)
            moved += 1
    if moved:
        log.warning("recovered %d pending file(s) already in Bronze", moved)
        if metrics:
            metrics.recovered_files.inc(moved)
    return moved


def _cycle(
    settings: Settings,
    table: Table,
    roots: _Roots,
    lock: LockHandle,
    now: datetime | None,
    metrics: CommitterMetrics | None,
) -> CommitResult:
    files = list_complete_files(roots.fs, roots.pending)
    if metrics:
        metrics.backlog_files.set(len(files))
    if not files:
        return CommitResult(files=0, events=0, committed_at=None)

    table.refresh()
    committed_at = _next_committed_at(_last_committed_at(table), now or datetime.now(UTC))
    schema = arrow_schema(table)

    parts: list[pa.Table] = []
    taken: list[str] = []
    events = 0
    for path in files:
        rel = roots.rel(path)
        records = list(read_jsonl_gz(roots.fs, path))
        if taken and events + len(records) > settings.max_events_per_cycle:
            break  # whole files only; the next cycle takes the rest
        parts.append(pa.Table.from_pylist([_to_row(r, rel, committed_at) for r in records], schema))
        taken.append(path)
        events += len(records)

    batch = pa.concat_tables(parts)
    del parts
    lock.verify()  # never append after losing the lock to a successor
    started = time.perf_counter()
    table.append(batch, snapshot_properties={WATERMARK_PROPERTY: committed_at.isoformat()})
    if metrics:
        metrics.commit_duration.observe(time.perf_counter() - started)
        metrics.events_committed.inc(events)

    for path in taken:
        _move_to_processed(roots, path)
    if metrics:
        metrics.backlog_files.set(len(files) - len(taken))
    return CommitResult(files=len(taken), events=events, committed_at=committed_at)


# ---------------------------------------------------------------------------- entry points


def commit_once(
    settings: Settings,
    catalog: Catalog,
    *,
    now: datetime | None = None,
    metrics: CommitterMetrics | None = None,
) -> CommitResult:
    """One committer run: lock, recover, one cycle."""
    roots = _roots(settings)
    with committer_lock(settings) as lock:
        table = catalog.load_table(IDENTIFIER)
        recovered = _recover(roots, table, metrics)
        res = _cycle(settings, table, roots, lock, now, metrics)
    return CommitResult(res.files, res.events, res.committed_at, recovered)


def commit_drain(
    settings: Settings, catalog: Catalog, *, metrics: CommitterMetrics | None = None
) -> list[CommitResult]:
    """Lock, recover, then cycle until pending/ is empty (Lite mode, daily refresh, backfill)."""
    roots = _roots(settings)
    results: list[CommitResult] = []
    with committer_lock(settings) as lock:
        table = catalog.load_table(IDENTIFIER)
        recovered = _recover(roots, table, metrics)
        while True:
            res = _cycle(settings, table, roots, lock, None, metrics)
            if res.files == 0:
                break
            results.append(res)
    if recovered:
        first = results[0] if results else CommitResult(0, 0, None)
        results[:1] = [CommitResult(first.files, first.events, first.committed_at, recovered)]
    return results


def run_service(
    settings: Settings, catalog: Catalog, stop: threading.Event, metrics: CommitterMetrics
) -> None:
    """Long-running committer (Full mode Compose service): hold the lock for life, recover once,
    then drain every `commit_interval_s` seconds until `stop` is set. It also runs lakehouse
    maintenance every `maintenance_interval_s` (first right after startup's drain): nothing
    else can, because maintenance needs the lock this service never releases."""
    from tracevault_ingest.maintenance import maintain_lakehouse  # imports this module

    roots = _roots(settings)
    next_maintenance = time.monotonic()
    with committer_lock(settings) as lock:
        table = catalog.load_table(IDENTIFIER)
        _recover(roots, table, metrics)
        while not stop.is_set():
            try:
                while True:
                    res = _cycle(settings, table, roots, lock, None, metrics)
                    if res.files:
                        log.info("committed %d events from %d files", res.events, res.files)
                    if res.files == 0 or stop.is_set():
                        break
                if settings.maintenance_interval_s > 0 and time.monotonic() >= next_maintenance:
                    next_maintenance = time.monotonic() + settings.maintenance_interval_s
                    lock.verify()
                    table.refresh()
                    log.info("maintenance: %s", maintain_lakehouse(settings, table))
                    metrics.maintenance_runs.inc()
            except CommitterLocked:
                raise
            except Exception:
                log.exception("commit cycle or maintenance failed; retrying next interval")
            stop.wait(settings.commit_interval_s)


@dataclass(frozen=True)
class BackfillResult:
    files: int
    events: int


def backfill(settings: Settings, catalog: Catalog, days: list[str] | None = None) -> BackfillResult:
    """Re-commit landing/processed files whose rows are missing from Bronze (e.g. after the
    table was lost or rebuilt). Files are matched by `landing_file`, so it is idempotent:
    a file already in Bronze is never appended twice."""
    roots = _roots(settings)
    processed = list_complete_files(roots.fs, roots.processed)
    rel = {p: p[len(roots.processed) + 1 :] for p in processed}
    if days:
        processed = [p for p in processed if any(rel[p].startswith(f"dt={d}/") for d in days)]
    with committer_lock(settings):
        table = catalog.load_table(IDENTIFIER)
        present = committed_landing_files(table, [rel[p] for p in processed])
        missing = [p for p in processed if rel[p] not in present]
        for path in missing:  # back to pending/: the normal cycle commits and moves them
            move(roots.fs, path, f"{roots.pending}/{rel[path]}")
    results = commit_drain(settings, catalog) if missing else []
    return BackfillResult(len(missing), sum(r.events for r in results))
