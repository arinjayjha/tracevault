"""Bronze (Iceberg) -> raw.bronze_spans (DuckDB) incremental loader.

Watermark = max(committed_at) already mirrored. committed_at is strictly increasing per commit
cycle and commits are sequential, so `committed_at > watermark` can never skip a row.
Rows are streamed as Arrow record batches; the table is never fully materialized in memory.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import duckdb
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue, BooleanExpression, GreaterThan, Reference

from tracevault_lakehouse.bronze import IDENTIFIER

MIRROR = "raw.bronze_spans"


@dataclass(frozen=True)
class LoadResult:
    watermark_before: datetime | None
    rows_loaded: int
    rows_total: int


def scalar(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    """First value of a query, fully consuming the result. DuckDB 2.0 refuses new statements
    on a connection while a previous result is only partially fetched (e.g. after fetchone)."""
    rows = con.execute(sql).fetchall()
    return rows[0][0] if rows else None


def load_bronze(catalog: Catalog, con: duckdb.DuckDBPyConnection, full: bool = False) -> LoadResult:
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    exists = scalar(
        con,
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = 'raw' AND table_name = 'bronze_spans'",
    )
    if full and exists:
        con.execute(f"DROP TABLE {MIRROR}")
        exists = 0

    watermark = None
    if exists:
        watermark = scalar(con, f"SELECT max(committed_at) FROM {MIRROR}")

    table = catalog.load_table(IDENTIFIER)
    row_filter: BooleanExpression = AlwaysTrue()
    if watermark is not None:
        row_filter = GreaterThan(term=Reference("committed_at"), value=watermark.isoformat())
    reader = table.scan(row_filter=row_filter).to_arrow_batch_reader()
    con.register("bronze_batch", reader)
    try:
        before = scalar(con, f"SELECT count(*) FROM {MIRROR}") if exists else 0
        if exists:
            con.execute(f"INSERT INTO {MIRROR} BY NAME SELECT * FROM bronze_batch")
        else:
            con.execute(f"CREATE TABLE {MIRROR} AS SELECT * FROM bronze_batch")
        total = scalar(con, f"SELECT count(*) FROM {MIRROR}")
    finally:
        con.unregister("bronze_batch")
    return LoadResult(watermark_before=watermark, rows_loaded=total - before, rows_total=total)
