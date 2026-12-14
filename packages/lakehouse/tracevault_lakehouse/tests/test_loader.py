"""Bronze -> DuckDB mirror: incremental by committed_at, and it follows schema evolution."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import duckdb
import pyarrow as pa
import pytest
from pyiceberg.io.pyarrow import ArrowScan

from tracevault_lakehouse import loader
from tracevault_lakehouse.bronze import IDENTIFIER, MIGRATIONS, arrow_schema, migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.loader import MIRROR, load_bronze

T0 = datetime(2026, 3, 1, 12, tzinfo=UTC)


def row(i: int, committed_at: datetime, **extra) -> dict:
    return {
        "event_id": f"0190a2b4-7c3d-7e5f-8a9b-{i:012d}",
        "schema_version": 2 if extra else 1,
        "trace_id": f"{i:032x}",
        "span_id": f"{i:016x}",
        "agent_name": "a",
        "span_type": "LLM_CALL",
        "span_name": "chat",
        "provider": "anthropic",
        "model_name": "claude-haiku-5-5",
        "status": "OK",
        "attempt": 1,
        "input_tokens": 100,
        "output_tokens": 10,
        "start_time": T0,
        "end_time": T0 + timedelta(seconds=1),
        "payload_truncated": False,
        "attributes": [],
        "environment": "test",
        "sdk_version": "0",
        "ingested_at": committed_at,
        "landing_file": f"dt=2026-03-01/{i}.jsonl.gz",
        "committed_at": committed_at,
        **extra,
    }


def append(table, rows: list[dict]) -> None:
    table.append(pa.Table.from_pylist(rows, arrow_schema(table)))


@pytest.fixture
def con(lite_env):
    with duckdb.connect(str(lite_env.duckdb_path), config={"TimeZone": "UTC"}) as c:
        yield c


def mirror_rows(con) -> list[tuple]:
    return con.execute(
        f"SELECT event_id, cached_input_tokens, reasoning_tokens FROM {MIRROR} ORDER BY event_id"
    ).fetchall()


def test_mirror_created_before_migration_002_gains_the_v2_columns(lite_env, con):
    catalog = get_catalog(lite_env)
    MIGRATIONS[0](catalog)  # a Bronze table from before schema v2
    append(catalog.load_table(IDENTIFIER), [row(1, T0), row(2, T0)])
    assert load_bronze(catalog, con).rows_loaded == 2
    cols = {r[0] for r in con.execute(f"DESCRIBE {MIRROR}").fetchall()}
    assert "cached_input_tokens" not in cols

    migrate(catalog)  # 002 adds cached_input_tokens / reasoning_tokens
    later = T0 + timedelta(minutes=1)
    append(
        catalog.load_table(IDENTIFIER),
        [row(3, later, cached_input_tokens=60, reasoning_tokens=4)],
    )
    res = load_bronze(catalog, con)

    assert res.rows_loaded == 1
    assert mirror_rows(con) == [
        ("0190a2b4-7c3d-7e5f-8a9b-000000000001", None, None),
        ("0190a2b4-7c3d-7e5f-8a9b-000000000002", None, None),
        ("0190a2b4-7c3d-7e5f-8a9b-000000000003", 60, 4),
    ]
    types = dict(
        con.execute(f"SELECT column_name, column_type FROM (DESCRIBE {MIRROR})").fetchall()
    )
    assert types["cached_input_tokens"] == "INTEGER"


def test_full_reload_matches_incremental(lite_env, con):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    table = catalog.load_table(IDENTIFIER)
    for i in range(3):
        append(table, [row(i, T0 + timedelta(minutes=i), cached_input_tokens=i)])
        load_bronze(catalog, con)
    incremental = mirror_rows(con)
    res = load_bronze(catalog, con, full=True)
    assert (res.watermark_before, res.rows_loaded) == (None, 3)
    assert mirror_rows(con) == incremental


def test_nothing_new_loads_nothing(lite_env, con):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    append(catalog.load_table(IDENTIFIER), [row(1, T0)])
    load_bronze(catalog, con)
    res = load_bronze(catalog, con)
    assert (res.rows_loaded, res.rows_total, res.watermark_before) == (0, 1, T0)


def test_data_files_are_read_in_bounded_chunks_with_the_same_result(lite_env, con, monkeypatch):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    table = catalog.load_table(IDENTIFIER)
    for i in range(5):  # five appends -> five data files
        append(table, [row(2 * i, T0), row(2 * i + 1, T0)])
    chunks: list[int] = []
    real = ArrowScan.to_table

    def spy(self, tasks):
        chunks.append(len(list(tasks)))
        return real(self, tasks)

    monkeypatch.setattr(loader, "CHUNK_ROWS", 4)
    monkeypatch.setattr(ArrowScan, "to_table", spy)
    assert load_bronze(catalog, con).rows_loaded == 10
    assert chunks == [2, 2, 1]  # whole files, at most CHUNK_ROWS rows per read


def test_a_failed_load_rolls_back_every_chunk(lite_env, con, monkeypatch):
    catalog = get_catalog(lite_env)
    migrate(catalog)
    table = catalog.load_table(IDENTIFIER)
    append(table, [row(1, T0)])
    load_bronze(catalog, con)
    later = T0 + timedelta(minutes=1)
    for i in range(3):
        append(table, [row(10 + i, later)])
    calls = {"n": 0}
    real = ArrowScan.to_table

    def fail_on_second_chunk(self, tasks):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("object store went away")
        return real(self, tasks)

    monkeypatch.setattr(loader, "CHUNK_ROWS", 1)
    monkeypatch.setattr(ArrowScan, "to_table", fail_on_second_chunk)
    with pytest.raises(OSError):
        load_bronze(catalog, con)
    assert con.execute(f"SELECT count(*) FROM {MIRROR}").fetchall()[0][0] == 1  # nothing half-done
    monkeypatch.undo()
    assert load_bronze(catalog, con).rows_loaded == 3  # watermark unchanged: retry loads all 3
