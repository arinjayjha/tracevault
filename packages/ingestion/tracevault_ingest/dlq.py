"""DLQ replay: inspect what was rejected, export it for fixing, re-submit the fixed events.

DLQ files are never modified (they are the audit trail; retention removes them after 30 days).
Re-submitted events go through `process_batch`, the same validation as the gateway: fixed
events land normally, still-broken ones produce new DLQ records. Re-submitting twice is
harmless: event_id is idempotent and Silver deduplicates.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tracevault_ingest.processing import MAX_EVENTS_PER_BATCH, process_batch
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz


def _records(settings: Settings, days: list[str] | None) -> Iterator[tuple[str, dict[str, Any]]]:
    fs, root = filesystem(settings.dlq_root)
    for path in list_complete_files(fs, root):
        rel = path[len(root) + 1 :]
        if days and not any(rel.startswith(f"dt={d}/") for d in days):
            continue
        for record in read_jsonl_gz(fs, path):
            yield rel, record


def _reason_keys(record: dict[str, Any]) -> list[str]:
    reason = record.get("error_reason")
    if isinstance(reason, list):  # Pydantic errors for one event
        return [
            f"{'.'.join(str(p) for p in e.get('loc', [])) or '<event>'}: {e.get('type')}"
            for e in reason
            if isinstance(e, dict)
        ]
    return [str(reason).split(":", 1)[0]]  # e.g. "unparseable batch"


@dataclass(frozen=True)
class DlqSummary:
    records: int
    by_reason: Counter[str]
    by_key: Counter[str]
    replayable: int


def inspect_dlq(settings: Settings, days: list[str] | None = None) -> DlqSummary:
    by_reason: Counter[str] = Counter()
    by_key: Counter[str] = Counter()
    records = replayable = 0
    for _, record in _records(settings, days):
        records += 1
        by_reason.update(_reason_keys(record))
        by_key[str(record.get("api_key_id") or "-")] += 1
        replayable += record.get("event_index") is not None
    return DlqSummary(records, by_reason, by_key, replayable)


def export_dlq(settings: Settings, out: Path, days: list[str] | None = None) -> int:
    """Write one JSON line per rejected *event* (whole unparseable bodies have no event):
    {"dlq_file", "event_index", "error_reason", "event"}. Edit `event`, then `submit_events`."""
    n = 0
    with out.open("w") as fh:
        for rel, record in _records(settings, days):
            if record.get("event_index") is None:
                continue
            try:
                event = json.loads(record["raw_body"])
            except ValueError:
                continue
            line = {
                "dlq_file": rel,
                "event_index": record["event_index"],
                "error_reason": record.get("error_reason"),
                "event": event,
            }
            fh.write(json.dumps(line) + "\n")
            n += 1
    return n


def submit_events(settings: Settings, path: Path) -> tuple[int, int]:
    """Re-submit the `event` of every line (an exported file, possibly edited)."""
    events = [json.loads(line)["event"] for line in path.read_text().splitlines() if line.strip()]
    accepted = rejected = 0
    for i in range(0, len(events), MAX_EVENTS_PER_BATCH):
        chunk = events[i : i + MAX_EVENTS_PER_BATCH]
        result = process_batch(
            json.dumps({"events": chunk}).encode(), settings, api_key_id="replay-dlq"
        )
        accepted += result.accepted
        rejected += len(result.rejected)
    return accepted, rejected
