"""Reconcile a Lite run against the simulator's ground-truth labels (plan §6).

  tracevault-pipeline reconcile       # after simulate -> commit -> load -> dbt

Checks, summed over every labelled day in $TRACEVAULT_DATA_DIR/sim/labels:
  * Bronze row count (Iceberg and the DuckDB mirror) == accepted events (exactly-once commit);
  * DLQ record count == expected DLQ records (a non-JSON body is ONE record);
  * Silver distinct event_ids == unique valid events, and Silver has no duplicate event_id;
  * error / timeout / retry span counts in Silver == the generator's;
  * every PII-labelled event carries a redaction marker in Silver (the dbt unit tests cover
    what is and isn't masked);
  * the runaway-loop traces Gold flags == the injected ones.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from tracevault_lakehouse.bronze import IDENTIFIER
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import Settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz


@dataclass(frozen=True)
class Check:
    name: str
    got: Any
    want: Any

    @property
    def ok(self) -> bool:
        return bool(self.got == self.want)

    def line(self) -> str:
        shown = f"{len(self.got)} traces" if isinstance(self.got, list) else self.got
        tail = "" if self.ok else f" (expected {self.want})"
        return f"{'ok  ' if self.ok else 'FAIL'}  {self.name}: {shown}{tail}"


def labels(data_dir: Path) -> list[dict[str, Any]]:
    files = sorted((data_dir / "sim" / "labels").glob("*.json"))
    return [json.loads(p.read_text()) for p in files]


def _dlq_records(dlq_root: str) -> int:
    fs, root = filesystem(dlq_root)
    return sum(sum(1 for _ in read_jsonl_gz(fs, p)) for p in list_complete_files(fs, root))


def reconcile(settings: Settings) -> list[Check]:
    days = labels(settings.data_dir)
    if not days:
        raise RuntimeError(f"no simulator labels under {settings.data_dir}/sim/labels")

    def total(key: str) -> int:
        return sum(int(day[key]) for day in days)

    bronze_rows = get_catalog(settings).load_table(IDENTIFIER).scan().count()
    with duckdb.connect(str(settings.duckdb_path), read_only=True) as con:

        def one(sql: str) -> Any:
            row = con.execute(sql).fetchone()
            assert row is not None
            return row[0]

        pii_ids = [e for day in days for e in day["pii_event_ids"]]
        con.execute(
            "CREATE TEMP TABLE pii_ids AS SELECT unnest($1::varchar[]) AS event_id", [pii_ids]
        )
        flagged = con.execute(
            "SELECT trace_id FROM gold.gold_anomalies "
            "WHERE anomaly_type = 'RUNAWAY_LOOP' ORDER BY trace_id"
        ).fetchall()
        silver_distinct = one("SELECT count(DISTINCT event_id) FROM silver.stg_spans")
        return [
            Check("bronze rows == accepted events", bronze_rows, total("expected_accepted")),
            Check(
                "mirror rows == bronze rows",
                one("SELECT count(*) FROM raw.bronze_spans"),
                bronze_rows,
            ),
            Check(
                "dlq records == expected",
                _dlq_records(settings.dlq_root),
                total("expected_dlq_records"),
            ),
            Check(
                "silver distinct event_ids == unique valid events",
                silver_distinct,
                total("valid_unique_events"),
            ),
            Check(
                "silver rows == distinct event_ids",
                one("SELECT count(*) FROM silver.stg_spans"),
                silver_distinct,
            ),
            Check(
                "silver ERROR spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE status = 'ERROR'"),
                total("error_spans"),
            ),
            Check(
                "silver TIMEOUT spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE status = 'TIMEOUT'"),
                total("timeout_spans"),
            ),
            Check(
                "silver retry spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE is_retry"),
                total("retry_spans"),
            ),
            Check(
                "PII-labelled events redacted in silver",
                one(
                    "SELECT count(*) FROM silver.stg_spans JOIN pii_ids USING (event_id) "
                    "WHERE concat_ws(' ', input_payload, output_payload, error_message) "
                    "LIKE '%[REDACTED_%'"
                ),
                len(pii_ids),
            ),
            Check(
                "runaway traces flagged == injected",
                [r[0] for r in flagged],
                sorted(t for day in days for t in day["runaway_trace_ids"]),
            ),
        ]
