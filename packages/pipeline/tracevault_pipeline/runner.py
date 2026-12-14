"""The whole pipeline as one plain-Python call: the fallback the plan keeps next to Dagster
(risk 2), and what `tracevault-pipeline run` executes. Same steps, same order as the assets.

  Lite:  migrate -> simulate (one day at a time) -> commit -> load -> dbt -> ops run -> export
  Full:  load -> dbt -> ops run -> export   (the committer service owns Bronze writes)
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import Settings
from tracevault_pipeline import ops, steps
from tracevault_pipeline.export_wasm import ExportResult, export_gold
from tracevault_sim.scenarios import DEFAULT_SEED, TRACES_PER_DAY


def run_pipeline(
    settings: Settings,
    *,
    days: Sequence[date] = (),
    traces_per_day: int = TRACES_PER_DAY,
    seed: str = DEFAULT_SEED,
    export_to: Path | None = None,
    run_id: str | None = None,
) -> tuple[dict[str, Any], ExportResult | None]:
    run_id = run_id or f"cli-{uuid.uuid4()}"
    db = settings.duckdb_path
    catalog = get_catalog(settings)

    def record(stage: steps.Stage) -> None:
        ops.record_stage(db, run_id, stage)
        print(f"[{stage.name}] {stage.seconds:.1f} s  in={stage.rows_in} out={stage.rows_out}")

    if settings.mode == "lite":
        record(steps.migrate_bronze(catalog))
        if days:
            record(steps.simulate_landing(days, traces_per_day=traces_per_day, seed=seed))
        record(steps.commit_bronze(settings, catalog))
    elif days:
        raise ValueError("Full mode never simulates into landing here: send traffic to the gateway")
    record(steps.load_mirror(settings, catalog))
    record(steps.dbt_build(db))
    run = ops.finalize_run(db, run_id, settings.mode)
    exported = export_gold(db, export_to) if export_to is not None else None
    return run, exported
