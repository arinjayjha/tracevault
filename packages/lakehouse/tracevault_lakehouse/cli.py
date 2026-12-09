"""`tracevault-lakehouse migrate | load [--full]`."""

from __future__ import annotations

import argparse
import sys

import duckdb

from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.loader import load_bronze
from tracevault_lakehouse.settings import load_settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tracevault-lakehouse")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate", help="create/upgrade bronze.raw_spans")
    load = sub.add_parser("load", help="mirror new Bronze rows into DuckDB raw.bronze_spans")
    load.add_argument("--full", action="store_true", help="rebuild the mirror from scratch")
    args = parser.parse_args(argv)

    settings = load_settings()
    catalog = get_catalog(settings)
    if args.cmd == "migrate":
        level = migrate(catalog)
        print(f"bronze.raw_spans at migration {level} (mode={settings.mode})")
    elif args.cmd == "load":
        settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(settings.duckdb_path), config={"TimeZone": "UTC"}) as con:
            res = load_bronze(catalog, con, full=args.full)
        print(
            f"loaded {res.rows_loaded} rows (watermark before: {res.watermark_before}); "
            f"mirror total {res.rows_total} -> {settings.duckdb_path}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
