"""Incremental Silver (and the Gold built on it) equals a --full-refresh rebuild, row for row,
after a second batch that brings a new day, a late-arriving span and a duplicate event."""

from __future__ import annotations

import shutil
from datetime import date, datetime, timedelta
from typing import Any

import duckdb
import uuid_utils

from tracevault_contracts import SpanEventV1

DAY1 = date(2026, 3, 2)
TRACES_PER_DAY = 150
GOLD = [
    "gold_kpis",
    "gold_traces_summary",
    "gold_trace_spans",
    "gold_hourly_metrics",
    "gold_tool_reliability",
    "gold_anomalies",
]


def _event(con: duckdb.DuckDBPyConnection, where: str) -> dict[str, Any]:
    """One v1 event from the mirror, as the dict a client would have sent."""
    cols = list(SpanEventV1.model_fields)
    cur = con.execute(
        f"SELECT {', '.join(cols)} FROM raw.bronze_spans "
        f"WHERE schema_version = 1 AND {where} ORDER BY event_id LIMIT 1"
    )
    row = cur.fetchone()
    assert row is not None, where
    out = dict(zip(cols, row, strict=True))
    for k, v in out.items():
        if isinstance(v, datetime):
            out[k] = v.isoformat()
    return out


def _diff(con: duckdb.DuckDBPyConnection, table: str) -> int:
    """Rows in one database and not the other (EXCEPT ALL keeps duplicates), both directions."""
    q = "SELECT count(*) FROM (SELECT * FROM {a}.{t} EXCEPT ALL SELECT * FROM {b}.{t})"
    a = con.execute(q.format(a="inc", b="rebuilt", t=table)).fetchone()
    b = con.execute(q.format(a="rebuilt", b="inc", t=table)).fetchone()
    assert a is not None and b is not None
    return int(a[0]) + int(b[0])


def test_incremental_silver_and_gold_equal_a_full_refresh(pipeline, tmp_path):
    # 1. Days 1-2, then a build.
    pipeline.simulate(DAY1, days=2, traces_per_day=TRACES_PER_DAY)
    pipeline.commit()
    pipeline.load()
    pipeline.dbt("build")

    with duckdb.connect(str(pipeline.db), config={"TimeZone": "UTC"}) as con:
        silver_before = con.execute("SELECT count(*) FROM silver.stg_spans").fetchone()
        day2 = f"start_time >= TIMESTAMPTZ '{DAY1 + timedelta(days=1)}'"
        duplicate = _event(con, f"span_type = 'LLM_CALL' AND {day2}")
        late = _event(
            con,
            f"span_type = 'TOOL_CALL' AND start_time < TIMESTAMPTZ '{DAY1 + timedelta(days=1)}'",
        )
    assert silver_before is not None

    # 2. Day 3, plus a span of a day-1 trace that arrives only now (a new sibling of a tool
    #    call), plus a second copy of an event Silver already holds.
    late = {**late, "event_id": str(uuid_utils.uuid7()), "span_id": "1a7e" * 4}
    pipeline.simulate(DAY1 + timedelta(days=2), days=1, traces_per_day=TRACES_PER_DAY)
    pipeline.deliver([late, duplicate])
    pipeline.commit()
    pipeline.load()
    pipeline.dbt("build")

    full_db = tmp_path / "full-refresh.duckdb"
    shutil.copy(pipeline.db, full_db)
    pipeline.dbt("build", "--full-refresh", db=full_db)

    with duckdb.connect(config={"TimeZone": "UTC"}) as con:
        con.execute(f"ATTACH '{pipeline.db}' AS inc (READ_ONLY)")
        con.execute(f"ATTACH '{full_db}' AS rebuilt (READ_ONLY)")

        # The second batch really exercised both paths.
        assert con.execute(
            "SELECT count(*) FROM inc.silver.stg_spans WHERE event_id = ?", [late["event_id"]]
        ).fetchone() == (1,)
        assert con.execute(
            "SELECT count(*) FROM inc.silver.stg_spans WHERE event_id = ?",
            [duplicate["event_id"]],
        ).fetchone() == (1,)
        assert con.execute(
            "SELECT count(*) FROM inc.raw.bronze_spans WHERE event_id = ?",
            [duplicate["event_id"]],
        ).fetchone() == (2,)
        n_inc, n_distinct = con.execute(
            "SELECT count(*), count(DISTINCT event_id) FROM inc.silver.stg_spans"
        ).fetchone() or (0, 0)
        assert n_inc == n_distinct > silver_before[0]
        assert (
            con.execute(
                "SELECT n_spans FROM inc.gold.gold_traces_summary WHERE trace_id = ?",
                [late["trace_id"]],
            ).fetchone()
            == con.execute(
                "SELECT count(*) FROM inc.silver.stg_spans WHERE trace_id = ?", [late["trace_id"]]
            ).fetchone()
        )

        assert _diff(con, "silver.stg_spans") == 0
        for table in GOLD:
            assert _diff(con, f"gold.{table}") == 0, table
