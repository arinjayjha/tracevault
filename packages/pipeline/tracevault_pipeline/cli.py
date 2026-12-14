"""tracevault-pipeline: the pipeline without Dagster (same steps as the asset graph).

tracevault-pipeline run [--days 30] [--end YYYY-MM-DD] [--export-dir DIR]
tracevault-pipeline export [--out DIR]
tracevault-pipeline reconcile
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

from tracevault_lakehouse.settings import load_settings
from tracevault_pipeline.export_wasm import ExportBudgetExceeded, export_gold
from tracevault_pipeline.paths import export_dir
from tracevault_pipeline.reconcile import reconcile
from tracevault_pipeline.runner import run_pipeline
from tracevault_pipeline.steps import window
from tracevault_sim.scenarios import DEFAULT_SEED, TRACES_PER_DAY


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tracevault-pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="Lite: simulate + commit; both modes: load, dbt, export")
    run.add_argument("--days", type=int, default=0, help="Lite: simulate this many days first")
    run.add_argument("--end", help="last simulated day (default: yesterday, UTC)")
    run.add_argument("--traces-per-day", type=int, default=TRACES_PER_DAY)
    run.add_argument("--seed", default=DEFAULT_SEED)
    run.add_argument("--export-dir", type=Path, default=None, help=f"default {export_dir()}")
    run.add_argument("--no-export", action="store_true")
    exp = sub.add_parser("export", help="Gold -> content-hashed ZSTD Parquet + manifest.json")
    exp.add_argument("--out", type=Path, default=None, help=f"default {export_dir()}")
    sub.add_parser("reconcile", help="check a simulated run against the generator's labels")
    args = parser.parse_args(argv)

    settings = load_settings()
    try:
        if args.cmd == "run":
            days = (
                window(args.days, date.fromisoformat(args.end) if args.end else None)
                if args.days
                else []
            )
            run_record, _ = run_pipeline(
                settings,
                days=days,
                traces_per_day=args.traces_per_day,
                seed=args.seed,
                export_to=None if args.no_export else (args.export_dir or export_dir()),
            )
            print(f"run {run_record['run_id']}: {run_record['duration_s']:.1f} s")
        elif args.cmd == "export":
            export_gold(settings.duckdb_path, args.out or export_dir())
        elif args.cmd == "reconcile":
            checks = reconcile(settings)
            for c in checks:
                print(c.line())
            failed = sum(not c.ok for c in checks)
            print(f"{len(checks) - failed}/{len(checks)} invariants hold")
            return 1 if failed else 0
    except ExportBudgetExceeded as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
