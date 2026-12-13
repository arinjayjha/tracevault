"""process_batch: the one validation + landing path, shared by the HTTP gateway and the
direct (in-process) path used by the daily refresh. A batch is `{"events": [...]}`.

Valid events are written to a durable landing file *before* the caller acknowledges them.
Invalid events go to the DLQ; one bad event never drops the rest of the batch. A body that is
not parseable as a batch at all becomes exactly ONE DLQ record (event_index = null).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import uuid_utils
from pydantic import ValidationError

from tracevault_contracts import SpanEvent
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import write_jsonl_gz

MAX_EVENTS_PER_BATCH = 1000


@dataclass
class BatchResult:
    accepted: int = 0
    rejected: list[dict[str, Any]] = field(default_factory=list)
    landing_file: str | None = None
    dlq_file: str | None = None
    dlq_records: int = 0

    def response(self) -> dict[str, Any]:
        return {"accepted": self.accepted, "rejected": self.rejected}


def _new_file_name() -> str:
    return f"{uuid_utils.uuid7()}.jsonl.gz"  # UUIDv7: names sort by creation time


def hash_source_ip(ip: str, salt: str) -> str:
    """Salted SHA-256: lets you group DLQ records by sender without storing the IP."""
    return hashlib.sha256(f"{salt}:{ip}".encode()).hexdigest()


def _dlq_record(
    raw: str,
    reason: Any,
    index: int | None,
    now: datetime,
    source_ip_hash: str | None,
    api_key_id: str | None,
) -> dict[str, Any]:
    return {
        "raw_body": raw,
        "error_reason": reason,
        "event_index": index,
        "received_at": now.isoformat(),
        "source_ip_hash": source_ip_hash,
        "api_key_id": api_key_id,  # the key's *name*, never the secret
    }


def process_batch(
    raw: bytes,
    settings: Settings,
    *,
    now: datetime | None = None,
    source_ip_hash: str | None = None,
    api_key_id: str | None = None,
) -> BatchResult:
    now = now or datetime.now(UTC)
    day = now.strftime("%Y-%m-%d")
    result = BatchResult()
    valid: list[dict[str, Any]] = []
    dlq: list[dict[str, Any]] = []

    try:
        body = json.loads(raw)
        events = body["events"] if isinstance(body, dict) else None
        if not isinstance(events, list):
            raise ValueError('body must be a JSON object with an "events" array')
        if len(events) > MAX_EVENTS_PER_BATCH:
            raise ValueError(f"batch has {len(events)} events; max is {MAX_EVENTS_PER_BATCH}")
    except (ValueError, KeyError, TypeError) as exc:
        text = raw.decode("utf-8", errors="replace")
        dlq.append(
            _dlq_record(text, f"unparseable batch: {exc}", None, now, source_ip_hash, api_key_id)
        )
        result.rejected.append({"index": None, "error": str(exc)})
        events = []

    for i, item in enumerate(events):
        try:
            event = SpanEvent.model_validate(item)
        except ValidationError as exc:
            reason = json.loads(exc.json(include_url=False, include_input=False))
            raw_item = json.dumps(item, default=str)
            dlq.append(_dlq_record(raw_item, reason, i, now, source_ip_hash, api_key_id))
            result.rejected.append({"index": i, "error": reason})
            continue
        record = event.model_dump(mode="json")
        record["ingested_at"] = now.isoformat()
        valid.append(record)

    if valid:
        rel = f"dt={day}/{_new_file_name()}"
        write_jsonl_gz(f"{settings.landing_root}/pending/{rel}", valid)
        result.landing_file = rel
        result.accepted = len(valid)
    if dlq:
        rel = f"dt={day}/{_new_file_name()}"
        write_jsonl_gz(f"{settings.dlq_root}/{rel}", dlq)
        result.dlq_file = rel
        result.dlq_records = len(dlq)
    return result
