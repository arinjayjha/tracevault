"""Dagster asset graph (plan Stage 5), mode-aware via TRACEVAULT_MODE.

  Lite:  bronze_migrations -> simulated_landing -> bronze_commit -> bronze_mirror
         -> dbt (seeds, Silver, intermediate, Gold, tests) -> ops_pipeline_runs -> gold_export
  Full:  bronze_raw_spans (observable source: the committer service owns Bronze writes, and
         Dagster never runs a second committer) -> bronze_mirror -> dbt -> ops_pipeline_runs
         -> gold_export; plus iceberg_maintenance on its own daily schedule.

ops_pipeline_runs comes before gold_export (the plan lists it after), so that the run's own row
is in the exported `pipeline_runs` file the dashboard shows.

  dagster asset materialize -m tracevault_pipeline.definitions --select '*'
  dagster dev -m tracevault_pipeline.definitions             (make orchestrate)

The dbt manifest is produced with `dbt parse` when it's missing (and by `dagster dev`).
"""

# No `from __future__ import annotations` here: Dagster inspects the `context` and `config`
# type hints at definition time and rejects string annotations.
import os
import subprocess
from collections.abc import Iterator, Mapping
from datetime import date
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetsDefinition,
    AssetSelection,
    Config,
    DataVersion,
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    ObserveResult,
    ScheduleDefinition,
    SourceAsset,
    asset,
    define_asset_job,
    in_process_executor,
    observable_source_asset,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from tracevault_lakehouse.bronze import IDENTIFIER
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import load_settings
from tracevault_pipeline import ops, steps
from tracevault_pipeline.export_wasm import export_gold
from tracevault_pipeline.paths import REPO_ROOT, dbt_project_dir, dbt_target_path, export_dir
from tracevault_sim.scenarios import DEFAULT_SEED, TRACES_PER_DAY

Materialized = MaterializeResult[Any]

MIRROR_KEY = AssetKey("bronze_mirror")


class Translator(DagsterDbtTranslator):
    """dbt's source raw.bronze_spans *is* the mirror asset, so the graph connects through it."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if (
            dbt_resource_props["resource_type"] == "source"
            and dbt_resource_props["source_name"] == "raw"
            and dbt_resource_props["name"] == "bronze_spans"
        ):
            return MIRROR_KEY
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        return "transform"


def dbt_project() -> DbtProject:
    project = DbtProject(
        project_dir=dbt_project_dir(),
        profiles_dir=dbt_project_dir(),
        target_path=dbt_target_path(),
    )
    project.prepare_if_dev()
    if not project.manifest_path.exists():
        env = {
            "TRACEVAULT_DUCKDB_PATH": str(load_settings().duckdb_path),  # profiles.yml needs it
            **os.environ,
            "DBT_TARGET_PATH": str(dbt_target_path()),
        }
        subprocess.run(
            [
                "dbt",
                "parse",
                "--project-dir",
                str(project.project_dir),
                "--profiles-dir",
                str(project.project_dir),
                "--quiet",
            ],
            cwd=REPO_ROOT,
            env=env,
            check=True,
        )
    return project


def _result(stage: steps.Stage) -> Materialized:
    meta: dict[str, Any] = {"seconds": round(stage.seconds, 2)}
    if stage.rows_in is not None:
        meta["rows_in"] = stage.rows_in
    if stage.rows_out is not None:
        meta["rows_out"] = stage.rows_out
    for k, v in stage.detail.items():
        if isinstance(v, (int, float, str, bool)):
            meta[k] = v
    return MaterializeResult(metadata=meta)


def _record(context: AssetExecutionContext, stage: steps.Stage) -> Materialized:
    ops.record_stage(load_settings().duckdb_path, context.run.run_id, stage)
    context.log.info(
        f"{stage.name}: {stage.seconds:.1f} s, in={stage.rows_in} out={stage.rows_out}"
    )
    return _result(stage)


class SimulationConfig(Config):
    """The simulated window: `days` complete UTC days ending `end` (default yesterday)."""

    days: int = int(os.environ.get("TRACEVAULT_SIM_DAYS", "30"))
    end: str | None = None
    traces_per_day: int = TRACES_PER_DAY
    seed: str = DEFAULT_SEED


# ---------------------------------------------------------------------------- Lite-only assets


@asset(group_name="ingest", description="Create/upgrade the Bronze Iceberg table.")
def bronze_migrations(context: AssetExecutionContext) -> Materialized:
    return _record(context, steps.migrate_bronze(get_catalog(load_settings())))


@asset(
    deps=[bronze_migrations],
    group_name="ingest",
    description="Seeded synthetic traffic, generated and landed one day at a time (direct path).",
)
def simulated_landing(context: AssetExecutionContext, config: SimulationConfig) -> Materialized:
    days = steps.window(config.days, date.fromisoformat(config.end) if config.end else None)
    stage = steps.simulate_landing(
        days, traces_per_day=config.traces_per_day, seed=config.seed, log=context.log.info
    )
    return _record(context, stage)


@asset(
    deps=[simulated_landing],
    group_name="ingest",
    description="commit-drain: landing/pending -> Bronze, under the committer lock.",
)
def bronze_commit(context: AssetExecutionContext) -> Materialized:
    settings = load_settings()
    return _record(context, steps.commit_bronze(settings, get_catalog(settings)))


# ---------------------------------------------------------------------------- Full-only assets


@observable_source_asset(
    name="bronze_raw_spans",
    group_name="ingest",
    description="Bronze in Lakekeeper, written only by the committer service.",
)
def bronze_raw_spans() -> ObserveResult:
    table = get_catalog(load_settings()).load_table(IDENTIFIER)
    snap = table.current_snapshot()
    total = snap.summary["total-records"] if snap and snap.summary else None
    return ObserveResult(
        data_version=DataVersion(str(snap.snapshot_id) if snap else "empty"),
        metadata={"snapshot_id": str(snap.snapshot_id) if snap else "", "records": int(total or 0)},
    )


@asset(group_name="maintenance", description="Retention, compaction, snapshot expiry (daily).")
def iceberg_maintenance(context: AssetExecutionContext) -> Materialized:
    settings = load_settings()
    return _result(steps.maintain(settings, get_catalog(settings)))


# ---------------------------------------------------------------------------- both modes


def _downstream(
    project: DbtProject, mirror_dep: AssetsDefinition | SourceAsset
) -> list[AssetsDefinition]:
    @asset(
        name="bronze_mirror",
        deps=[mirror_dep],
        group_name="ingest",
        description="New Bronze rows -> DuckDB raw.bronze_spans (bounded chunks).",
    )
    def bronze_mirror(context: AssetExecutionContext) -> Materialized:
        settings = load_settings()
        return _record(context, steps.load_mirror(settings, get_catalog(settings)))

    @dbt_assets(
        manifest=project.manifest_path, project=project, dagster_dbt_translator=Translator()
    )
    def tracevault_dbt(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
        db = load_settings().duckdb_path
        # profiles.yml reads TRACEVAULT_DUCKDB_PATH, and dbt subprocesses inherit os.environ.
        os.environ.setdefault("TRACEVAULT_DUCKDB_PATH", str(db))
        t0 = steps._now()
        silver_before = steps.warehouse_counts(db)["silver.stg_spans"]
        dbt.cli(["source", "freshness"], raise_on_error=True).wait()
        yield from dbt.cli(["build"], context=context).stream()
        ops.record_stage(db, context.run.run_id, steps.dbt_stage(t0, db, silver_before))

    @asset(
        deps=[tracevault_dbt],
        group_name="serve",
        description="One ops.pipeline_runs row for this run (exported for Pipeline Health).",
    )
    def ops_pipeline_runs(context: AssetExecutionContext) -> Materialized:
        settings = load_settings()
        run = ops.finalize_run(settings.duckdb_path, context.run.run_id, settings.mode)
        meta = {k: v for k, v in run.items() if isinstance(v, (int, float, str)) and k != "stages"}
        return MaterializeResult(metadata=meta)

    @asset(
        deps=[ops_pipeline_runs],
        group_name="serve",
        description="Gold -> content-hashed ZSTD Parquet + manifest.json (fails over 15 MB).",
    )
    def gold_export(context: AssetExecutionContext) -> Materialized:
        res = export_gold(load_settings().duckdb_path, export_dir(), log=context.log.info)
        meta: dict[str, Any] = {"total_bytes": res.total_bytes, "out_dir": str(res.out_dir)}
        for f in res.files:
            meta[f"{f.view}_rows"] = f.rows
            meta[f"{f.view}_bytes"] = f.bytes
        return MaterializeResult(metadata=meta)

    return [bronze_mirror, tracevault_dbt, ops_pipeline_runs, gold_export]


def build_definitions(mode: str) -> Definitions:
    project = dbt_project()
    resources = {"dbt": DbtCliResource(project_dir=project)}
    if mode == "lite":
        ingest: list[AssetsDefinition] = [bronze_migrations, simulated_landing, bronze_commit]
        rest = _downstream(project, bronze_commit)
        refresh = define_asset_job(
            "refresh",
            selection=AssetSelection.assets(*ingest, *rest),
            executor_def=in_process_executor,
        )
        return Definitions(
            assets=[*ingest, *rest],
            jobs=[refresh],
            schedules=[
                ScheduleDefinition(
                    name="daily_refresh",
                    job=refresh,
                    cron_schedule="0 5 * * *",
                    default_status=DefaultScheduleStatus.STOPPED,
                )
            ],
            resources=resources,
            executor=in_process_executor,
        )
    if mode == "full":
        rest = _downstream(project, bronze_raw_spans)
        refresh = define_asset_job(
            "refresh", selection=AssetSelection.assets(*rest), executor_def=in_process_executor
        )
        maintenance = define_asset_job(
            "maintenance", selection=AssetSelection.assets(iceberg_maintenance)
        )
        return Definitions(
            assets=[bronze_raw_spans, *rest, iceberg_maintenance],
            jobs=[refresh, maintenance],
            schedules=[
                ScheduleDefinition(
                    name="hourly_refresh",
                    job=refresh,
                    cron_schedule="15 * * * *",
                    default_status=DefaultScheduleStatus.STOPPED,
                ),
                ScheduleDefinition(
                    name="daily_maintenance",
                    job=maintenance,
                    cron_schedule="30 4 * * *",
                    default_status=DefaultScheduleStatus.STOPPED,
                ),
            ],
            resources=resources,
            executor=in_process_executor,
        )
    raise ValueError(f"TRACEVAULT_MODE must be lite or full, not {mode!r}")


defs = build_definitions(os.environ.get("TRACEVAULT_MODE", "lite"))
