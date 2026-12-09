"""`tracevault-ingest commit-once | commit-drain`."""

from __future__ import annotations

import argparse
import sys

from tracevault_ingest.committer import commit_drain, commit_once
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import load_settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tracevault-ingest")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("commit-once", help="one committer cycle (<= max events)")
    sub.add_parser("commit-drain", help="repeat cycles until landing/pending is empty")
    args = parser.parse_args(argv)

    settings = load_settings()
    catalog = get_catalog(settings)
    results = (
        [commit_once(settings, catalog)]
        if args.cmd == "commit-once"
        else commit_drain(settings, catalog)
    )
    for r in results:
        print(f"committed {r.events} events from {r.files} files at {r.committed_at}")
    if not any(r.files for r in results):
        print("nothing pending")
    return 0


if __name__ == "__main__":
    sys.exit(main())
