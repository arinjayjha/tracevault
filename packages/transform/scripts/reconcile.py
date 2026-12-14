"""Reconcile a Lite pipeline run against the simulator's ground-truth labels (plan §6).

uv run python packages/transform/scripts/reconcile.py      # after sim -> commit -> load -> dbt

Checks, summed over every labelled day in $TRACEVAULT_DATA_DIR/sim/labels:
  * Bronze row count (Iceberg and the DuckDB mirror) == accepted events (exactly-once commit);
  * DLQ record count == expected DLQ records (a non-JSON body is ONE record);
  * Silver distinct event_ids == unique valid events, and Silver has no duplicate event_id;
  * error / timeout / retry span counts in Silver == the generator's;
  * every PII-labelled event carries a redaction marker in Silver (the dbt unit tests cover
    what is and isn't masked);
  * the runaway-loop traces Gold flags == the injected ones.
Exits 1 if any check fails.
"""

from __future__ import annotations

import json
import sys
from typing import Any

import duckdb

from tracevault_lakehouse.bronze import IDENTIFIER
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import load_settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz


def _labels(data_dir: Any) -> list[dict[str, Any]]:
    files = sorted((data_dir / "sim" / "labels").glob("*.json"))
    return [json.loads(p.read_text()) for p in files]


def _dlq_records(dlq_root: str) -> int:
    fs, root = filesystem(dlq_root)
    return sum(sum(1 for _ in read_jsonl_gz(fs, p)) for p in list_complete_files(fs, root))


def main() -> int:
    settings = load_settings()
    labels = _labels(settings.data_dir)
    if not labels:
        print(f"no simulator labels under {settings.data_dir}/sim/labels", file=sys.stderr)
        return 1

    def total(key: str) -> int:
        return sum(int(day[key]) for day in labels)

    bronze_rows = get_catalog(settings).load_table(IDENTIFIER).scan().count()
    with duckdb.connect(str(settings.duckdb_path), read_only=True) as con:

        def one(sql: str) -> Any:
            row = con.execute(sql).fetchone()
            assert row is not None
            return row[0]

        pii_ids = [e for day in labels for e in day["pii_event_ids"]]
        con.execute(
            "CREATE TEMP TABLE pii_ids AS SELECT unnest($1::varchar[]) AS event_id", [pii_ids]
        )
        runaway = sorted(t for day in labels for t in day["runaway_trace_ids"])
        checks: list[tuple[str, Any, Any]] = [
            ("bronze rows == accepted events", bronze_rows, total("expected_accepted")),
            (
                "mirror rows == bronze rows",
                one("SELECT count(*) FROM raw.bronze_spans"),
                bronze_rows,
            ),
            (
                "dlq records == expected",
                _dlq_records(settings.dlq_root),
                total("expected_dlq_records"),
            ),
            (
                "silver distinct event_ids == unique valid events",
                one("SELECT count(DISTINCT event_id) FROM silver.stg_spans"),
                total("valid_unique_events"),
            ),
            (
                "silver rows == distinct event_ids",
                one("SELECT count(*) FROM silver.stg_spans"),
                one("SELECT count(DISTINCT event_id) FROM silver.stg_spans"),
            ),
            (
                "silver ERROR spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE status = 'ERROR'"),
                total("error_spans"),
            ),
            (
                "silver TIMEOUT spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE status = 'TIMEOUT'"),
                total("timeout_spans"),
            ),
            (
                "silver retry spans == generated",
                one("SELECT count(*) FROM silver.stg_spans WHERE is_retry"),
                total("retry_spans"),
            ),
            (
                "PII-labelled events redacted in silver",
                one(
                    "SELECT count(*) FROM silver.stg_spans JOIN pii_ids USING (event_id) "
                    "WHERE concat_ws(' ', input_payload, output_payload, error_message) "
                    "LIKE '%[REDACTED_%'"
                ),
                len(pii_ids),
            ),
            (
                "runaway traces flagged == injected",
                [
                    r[0]
                    for r in con.execute(
                        "SELECT trace_id FROM gold.gold_anomalies "
                        "WHERE anomaly_type = 'RUNAWAY_LOOP' ORDER BY trace_id"
                    ).fetchall()
                ],
                runaway,
            ),
        ]

    failed = 0
    for name, got, want in checks:
        ok = got == want
        failed += not ok
        shown = f"{len(got)} traces" if isinstance(got, list) else got
        print(
            f"{'ok  ' if ok else 'FAIL'}  {name}: {shown}" + ("" if ok else f" (expected {want})")
        )
    print(f"{len(checks) - failed}/{len(checks)} invariants hold over {len(labels)} days")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
