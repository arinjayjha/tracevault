"""export_gold: content-hashed ZSTD Parquet + manifest, and the 15 MB budget."""

from __future__ import annotations

import json

import duckdb
import pytest
from tracevault_pipeline.export_wasm import TABLES, ExportBudgetExceeded, export_gold


def _warehouse(path, *, with_runs: bool = True, trace_rows: int = 3) -> None:
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA gold; CREATE SCHEMA ops")
        for view, table in TABLES.items():
            if view == "pipeline_runs" and not with_runs:
                continue
            if view == "kpis":
                con.execute(
                    f"CREATE TABLE {table} AS SELECT 3::bigint AS total_traces, "
                    "TIMESTAMPTZ '2026-03-03 23:59:00+00' AS data_through"
                )
            else:
                con.execute(
                    f"CREATE TABLE {table} AS SELECT i AS id, repeat('x', 50) AS payload "
                    f"FROM range({trace_rows if view == 'traces' else 2}) t(i)"
                )


def test_export_writes_hashed_files_and_a_manifest_that_matches_the_tables(tmp_path):
    db, out = tmp_path / "w.duckdb", tmp_path / "web"
    _warehouse(db)
    res = export_gold(db, out, log=lambda _: None)

    manifest = json.loads((out / "manifest.json").read_text())
    assert set(manifest["files"]) == set(TABLES)
    assert manifest["data_through"] == "2026-03-03T23:59:00+00:00"
    assert manifest["total_bytes"] == sum(f.bytes for f in res.files)
    with duckdb.connect() as con:
        for view, entry in manifest["files"].items():
            path = out / entry["file"]
            assert path.name.startswith(f"{view}.") and len(path.name.split(".")[1]) == 12
            n = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()
            assert n == (entry["rows"],)
            codecs = con.execute(
                f"SELECT DISTINCT compression FROM parquet_metadata('{path}')"
            ).fetchall()
            assert codecs == [("ZSTD",)]
    assert not list(out.glob(".export-*")), "staging dir left behind"


def test_a_new_export_replaces_the_old_files(tmp_path):
    db, out = tmp_path / "w.duckdb", tmp_path / "web"
    _warehouse(db)
    first = {f.file for f in export_gold(db, out, log=lambda _: None).files}
    with duckdb.connect(str(db)) as con:
        con.execute("INSERT INTO gold.gold_traces_summary VALUES (99, 'new')")
    second = {f.file for f in export_gold(db, out, log=lambda _: None).files}

    changed = first - second
    assert len(changed) == 1 and next(iter(changed)).startswith("traces.")
    assert {p.name for p in out.glob("*.parquet")} == second


def test_over_budget_fails_and_leaves_the_previous_export_untouched(tmp_path):
    db, out = tmp_path / "w.duckdb", tmp_path / "web"
    _warehouse(db)
    export_gold(db, out, log=lambda _: None)
    before = {p.name: p.read_bytes() for p in out.iterdir()}
    with duckdb.connect(str(db)) as con:
        con.execute(
            "INSERT INTO gold.gold_traces_summary "
            "SELECT 1000 + i, md5(i::varchar) FROM range(5000) t(i)"
        )

    with pytest.raises(ExportBudgetExceeded, match="budget"):
        export_gold(db, out, budget_bytes=20_000, log=lambda _: None)
    assert {p.name: p.read_bytes() for p in out.iterdir()} == before


def test_pipeline_runs_is_optional_but_gold_tables_are_not(tmp_path):
    db, out = tmp_path / "w.duckdb", tmp_path / "web"
    _warehouse(db, with_runs=False)
    res = export_gold(db, out, log=lambda _: None)
    assert "pipeline_runs" not in {f.view for f in res.files}

    with duckdb.connect(str(db)) as con:
        con.execute("DROP TABLE gold.gold_anomalies")
    with pytest.raises(RuntimeError, match=r"gold\.gold_anomalies"):
        export_gold(db, out, log=lambda _: None)
