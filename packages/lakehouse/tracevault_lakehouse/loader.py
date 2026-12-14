"""Bronze (Iceberg) -> raw.bronze_spans (DuckDB) incremental loader.

Watermark = max(committed_at) already mirrored. committed_at is strictly increasing per commit
cycle and commits are sequential, so `committed_at > watermark` can never skip a row.

Memory: PyIceberg 0.12's `to_arrow_batch_reader()` is not a stream. It reads every data file
of the scan in parallel (`executor.map` over fully materialized tasks) and holds the batches
until they are consumed: 0.56 GB for a 22 MB, 30-day Bronze (docs/versions.md). So the scan is
only *planned* here (metadata), and data files are read and inserted in chunks of about
`CHUNK_ROWS` rows. Memory is bounded by one chunk, not by the table. All chunks go in one
DuckDB transaction: a failed load leaves the mirror, and so the watermark, unchanged.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue, BooleanExpression, GreaterThan, Reference
from pyiceberg.io.pyarrow import ArrowScan, schema_to_pyarrow
from pyiceberg.table import FileScanTask, Table

from tracevault_lakehouse.bronze import IDENTIFIER

MIRROR = "raw.bronze_spans"
CHUNK_ROWS = 50_000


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


def _add_new_columns(con: duckdb.DuckDBPyConnection, schema: pa.Schema) -> None:
    """Follow Bronze schema evolution: add columns the mirror lacks (older rows read null).
    Types come from DuckDB's own mapping of an empty Arrow table with the Bronze schema."""
    have = {r[0] for r in con.execute(f"DESCRIBE {MIRROR}").fetchall()}
    if not set(schema.names) - have:
        return
    con.register("bronze_schema_probe", schema.empty_table())
    try:
        for name, dtype, *_ in con.execute("DESCRIBE bronze_schema_probe").fetchall():
            if name not in have:
                con.execute(f'ALTER TABLE {MIRROR} ADD COLUMN "{name}" {dtype}')
    finally:
        con.unregister("bronze_schema_probe")


def _chunks(tasks: list[FileScanTask], max_rows: int) -> Iterator[list[FileScanTask]]:
    """Whole data files per chunk, about max_rows rows each (a bigger file is a chunk alone)."""
    chunk: list[FileScanTask] = []
    rows = 0
    for task in tasks:
        if chunk and rows + task.file.record_count > max_rows:
            yield chunk
            chunk, rows = [], 0
        chunk.append(task)
        rows += task.file.record_count
    if chunk:
        yield chunk


def _read_chunks(table: Table, row_filter: BooleanExpression) -> Iterator[pa.Table]:
    scan = table.scan(row_filter=row_filter)
    arrow = ArrowScan(
        table_metadata=table.metadata,
        io=table.io,
        projected_schema=scan.projection(),
        row_filter=scan.row_filter,
        case_sensitive=scan.case_sensitive,
    )
    for chunk in _chunks(list(scan.plan_files()), CHUNK_ROWS):
        yield arrow.to_table(chunk)


def load_bronze(catalog: Catalog, con: duckdb.DuckDBPyConnection, full: bool = False) -> LoadResult:
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    exists = scalar(
        con,
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = 'raw' AND table_name = 'bronze_spans'",
    )
    table = catalog.load_table(IDENTIFIER)
    schema = schema_to_pyarrow(table.schema(), include_field_ids=False)

    con.execute("BEGIN TRANSACTION")
    try:
        if full and exists:
            con.execute(f"DROP TABLE {MIRROR}")
            exists = 0
        watermark = scalar(con, f"SELECT max(committed_at) FROM {MIRROR}") if exists else None
        if exists:
            _add_new_columns(con, schema)
        else:  # create from the Bronze schema, so even an empty Bronze gives a typed mirror
            con.register("bronze_chunk", schema.empty_table())
            con.execute(f"CREATE TABLE {MIRROR} AS SELECT * FROM bronze_chunk")
            con.unregister("bronze_chunk")
        before = scalar(con, f"SELECT count(*) FROM {MIRROR}")

        row_filter: BooleanExpression = AlwaysTrue()
        if watermark is not None:
            row_filter = GreaterThan(term=Reference("committed_at"), value=watermark.isoformat())
        for rows in _read_chunks(table, row_filter):
            con.register("bronze_chunk", rows)
            con.execute(f"INSERT INTO {MIRROR} BY NAME SELECT * FROM bronze_chunk")
            con.unregister("bronze_chunk")
            del rows
        total = scalar(con, f"SELECT count(*) FROM {MIRROR}")
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return LoadResult(watermark_before=watermark, rows_loaded=total - before, rows_total=total)
