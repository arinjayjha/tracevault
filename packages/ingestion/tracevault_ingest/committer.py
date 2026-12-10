"""The single committer: landing/pending -> one Iceberg append per cycle -> landing/processed.

Design (docs/project-plan.md §2):
- Exactly one instance (lock). Two concurrent appends would conflict / duplicate data.
- Tracks *files*, not a filename watermark: concurrent uploads finish out of order.
- Takes whole files, oldest first, up to max_events_per_cycle; streams one append.
- committed_at = max(now, last_committed_at + 1us), persisted in the snapshot summary, so the
  Bronze loader's `committed_at > watermark` can never skip a row.
Crash recovery (skip files already in Bronze via landing_file) arrives in Stage 3.
"""

from __future__ import annotations

import fcntl
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from tracevault_lakehouse.bronze import IDENTIFIER, WATERMARK_PROPERTY, arrow_schema
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, move, read_jsonl_gz

_TIMESTAMP_COLUMNS = ("start_time", "end_time", "ingested_at", "committed_at")


class CommitterLocked(RuntimeError):
    pass


@dataclass(frozen=True)
class CommitResult:
    files: int
    events: int
    committed_at: datetime | None


@contextmanager
def committer_lock(settings: Settings) -> Iterator[None]:
    # Stage 3 replaces this with a Postgres advisory lock in Full mode.
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    with open(settings.data_dir / "committer.lock", "w") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CommitterLocked("another committer holds the lock") from exc
        yield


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


def commit_once(
    settings: Settings, catalog: Catalog, *, now: datetime | None = None
) -> CommitResult:
    fs, landing = filesystem(settings.landing_root)
    pending_root, processed_root = f"{landing}/pending", f"{landing}/processed"

    with committer_lock(settings):
        files = list_complete_files(fs, pending_root)
        if not files:
            return CommitResult(files=0, events=0, committed_at=None)

        table = catalog.load_table(IDENTIFIER)
        committed_at = _next_committed_at(_last_committed_at(table), now or datetime.now(UTC))

        rows: list[dict[str, Any]] = []
        taken: list[str] = []
        for path in files:
            rel = path[len(pending_root) + 1 :]
            records = list(read_jsonl_gz(fs, path))
            if taken and len(rows) + len(records) > settings.max_events_per_cycle:
                break  # whole files only; the next cycle takes the rest
            rows.extend(_to_row(r, rel, committed_at) for r in records)
            taken.append(path)

        batch = pa.Table.from_pylist(rows, schema=arrow_schema(table))
        table.append(batch, snapshot_properties={WATERMARK_PROPERTY: committed_at.isoformat()})

        for path in taken:
            move(fs, path, processed_root + path[len(pending_root) :])
        return CommitResult(files=len(taken), events=len(rows), committed_at=committed_at)


def commit_drain(settings: Settings, catalog: Catalog) -> list[CommitResult]:
    """Repeat commit_once until pending/ is empty (Lite mode / daily refresh)."""
    results: list[CommitResult] = []
    while True:
        res = commit_once(settings, catalog)
        if res.files == 0:
            return results
        results.append(res)
