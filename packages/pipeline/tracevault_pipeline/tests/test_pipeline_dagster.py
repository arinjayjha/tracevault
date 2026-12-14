"""The Dagster asset graph: its shape in each mode, and a real Lite refresh end to end."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
from dagster import AssetKey
from tracevault_pipeline.definitions import build_definitions
from tracevault_pipeline.reconcile import reconcile


@pytest.fixture(scope="module")
def dbt_target(tmp_path_factory) -> Iterator[Path]:
    """A private dbt target/ (manifest.json is parsed into it once per module)."""
    target = tmp_path_factory.mktemp("dbt-target")
    old = os.environ.get("DBT_TARGET_PATH")
    os.environ["DBT_TARGET_PATH"] = str(target)
    yield target
    if old is None:
        os.environ.pop("DBT_TARGET_PATH", None)
    else:
        os.environ["DBT_TARGET_PATH"] = old


def _graph(mode: str):
    defs = build_definitions(mode)
    graph = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}

    def parents(key: str) -> set[str]:
        node = graph.get(AssetKey.from_user_string(key))
        return {p.to_user_string() for p in node.parent_keys}

    return defs, keys, parents


def test_lite_graph_simulates_commits_then_builds(dbt_target):
    defs, keys, parents = _graph("lite")

    assert {"bronze_migrations", "simulated_landing", "bronze_commit", "bronze_mirror"} <= keys
    assert {"bronze_raw_spans", "iceberg_maintenance"}.isdisjoint(keys)
    assert parents("simulated_landing") == {"bronze_migrations"}
    assert parents("bronze_commit") == {"simulated_landing"}
    assert parents("bronze_mirror") == {"bronze_commit"}
    # dbt's source raw.bronze_spans is the mirror asset, so Silver hangs off it.
    assert "bronze_mirror" in parents("silver/stg_spans")
    gold = {k for k in keys if k.startswith("gold/")}
    assert len(gold) == 6 and gold <= parents("ops_pipeline_runs")
    assert parents("gold_export") == {"ops_pipeline_runs"}
    assert [s.name for s in defs.schedules] == ["daily_refresh"]


def test_full_graph_never_commits(dbt_target):
    defs, keys, parents = _graph("full")

    assert {"bronze_migrations", "simulated_landing", "bronze_commit"}.isdisjoint(keys)
    assert parents("bronze_mirror") == {"bronze_raw_spans"}
    assert "iceberg_maintenance" in keys
    assert sorted(s.name for s in defs.schedules) == ["daily_maintenance", "hourly_refresh"]
    maintenance = defs.resolve_job_def("maintenance")
    assert {k.to_user_string() for k in maintenance.asset_layer.executable_asset_keys} == {
        "iceberg_maintenance"
    }


def test_lite_refresh_runs_end_to_end(lite_env, tmp_path, monkeypatch, dbt_target):
    web = tmp_path / "web"
    monkeypatch.setenv("TRACEVAULT_EXPORT_DIR", str(web))
    job = build_definitions("lite").resolve_job_def("refresh")
    config = {"days": 2, "end": "2026-03-03", "traces_per_day": 120}

    result = job.execute_in_process(run_config={"ops": {"simulated_landing": {"config": config}}})

    assert result.success
    manifest = json.loads((web / "manifest.json").read_text())
    with duckdb.connect(str(lite_env.duckdb_path), read_only=True) as con:
        # Plan Stage 5 verification: manifest row counts match what dbt built.
        for view, entry in manifest["files"].items():
            assert con.execute(f"SELECT count(*) FROM {entry['table']}").fetchone() == (
                entry["rows"],
            ), view
        run = con.execute(
            "SELECT run_id, mode, accepted_events, committed_events, mirror_rows_loaded, "
            "silver_rows_added, bronze_duplicates_removed FROM ops.pipeline_runs"
        ).fetchall()
    assert manifest["files"]["pipeline_runs"]["rows"] == 1
    (run_id, mode, accepted, committed, loaded, silver_added, dups) = run[0]
    assert (run_id, mode) == (result.run_id, "lite")
    assert accepted == committed == loaded == silver_added + dups and dups > 0
    assert all(c.ok for c in reconcile(lite_env)), [c.line() for c in reconcile(lite_env)]
