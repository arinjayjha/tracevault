"""`tracevault-ingest <command>`: operate the ingestion side of the lakehouse.

  migrate        create/upgrade bronze.raw_spans
  commit-once    one committer run (recover, then one cycle of <= max events)
  commit-drain   recover, then cycle until landing/pending is empty
  committer      long-running committer service (Full mode), /metrics on :9101
  maintain       retention (30 days), small-file compaction, snapshot expiry (7 days)
  backfill       re-commit landing/processed files missing from Bronze (idempotent)
  replay-dlq     inspect | export --out FILE | submit FILE   (fix rejected events, re-send)
Exit codes: 0 ok, 1 error, 2 another committer holds the lock.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from pathlib import Path
from typing import Any

from tracevault_ingest.committer import (
    CommitResult,
    CommitterLocked,
    CommitterMetrics,
    backfill,
    commit_drain,
    commit_once,
    run_service,
)
from tracevault_ingest.dlq import export_dlq, inspect_dlq, submit_events
from tracevault_ingest.maintenance import expire_mirror, run_maintenance
from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import load_settings


def _print_results(results: list[CommitResult]) -> None:
    for r in results:
        if r.recovered:
            print(f"recovered {r.recovered} file(s) already in Bronze (moved to processed/)")
        if r.files:
            print(f"committed {r.events} events from {r.files} files at {r.committed_at}")
    if not any(r.files for r in results):
        print("nothing pending")


def _serve(settings: Any, catalog: Any, port: int) -> None:
    from prometheus_client import start_http_server

    metrics = CommitterMetrics()
    start_http_server(port, registry=metrics.registry)
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    print(
        f"committer running (mode={settings.mode}, every {settings.commit_interval_s}s, "
        f"metrics on :{port})",
        flush=True,
    )
    run_service(settings, catalog, stop, metrics)


def _replay(settings: Any, args: argparse.Namespace) -> int:
    if args.action == "inspect":
        s = inspect_dlq(settings, args.dt)
        print(f"{s.records} DLQ records ({s.replayable} replayable events)")
        print("by reason:")
        for reason, n in s.by_reason.most_common():
            print(f"  {n:>7}  {reason}")
        print("by API key:")
        for key, n in s.by_key.most_common():
            print(f"  {n:>7}  {key}")
    elif args.action == "export":
        n = export_dlq(settings, args.out, args.dt)
        print(f"exported {n} events to {args.out}; fix them, then `replay-dlq submit {args.out}`")
    else:
        accepted, rejected = submit_events(settings, args.file)
        print(f"accepted {accepted}, rejected {rejected} (rejected ones are back in the DLQ)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tracevault-ingest", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate", help="create/upgrade bronze.raw_spans")
    sub.add_parser("commit-once", help="recover, then one committer cycle (<= max events)")
    sub.add_parser("commit-drain", help="recover, then cycle until landing/pending is empty")
    svc = sub.add_parser("committer", help="long-running committer service")
    svc.add_argument("--metrics-port", type=int, default=9101)
    mnt = sub.add_parser("maintain", help="retention, compaction, snapshot expiry")
    mnt.add_argument("--retention-days", type=int, default=30)
    mnt.add_argument("--snapshot-days", type=int, default=7)
    mnt.add_argument("--min-files", type=int, default=8, help="compact partitions with >= N files")
    bf = sub.add_parser("backfill", help="re-commit processed files missing from Bronze")
    bf.add_argument("--dt", action="append", help="only this landing date (repeatable)")
    dlq = sub.add_parser("replay-dlq", help="inspect / export / submit DLQ records")
    dlq_sub = dlq.add_subparsers(dest="action", required=True)
    for name in ("inspect", "export"):
        a = dlq_sub.add_parser(name)
        a.add_argument("--dt", action="append", help="only this DLQ date (repeatable)")
        if name == "export":
            a.add_argument("--out", required=True, type=Path)
    dlq_sub.add_parser("submit").add_argument("file", type=Path)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = load_settings()
    catalog = get_catalog(settings)
    try:
        if args.cmd == "migrate":
            print(f"bronze.raw_spans at migration {migrate(catalog)} (mode={settings.mode})")
        elif args.cmd == "commit-once":
            _print_results([commit_once(settings, catalog)])
        elif args.cmd == "commit-drain":
            _print_results(commit_drain(settings, catalog))
        elif args.cmd == "committer":
            _serve(settings, catalog, args.metrics_port)
        elif args.cmd == "maintain":
            try:
                m = run_maintenance(
                    settings,
                    catalog,
                    retention_days=args.retention_days,
                    snapshot_max_age_days=args.snapshot_days,
                    min_files_to_compact=args.min_files,
                )
            except CommitterLocked:
                n = expire_mirror(settings, retention_days=args.retention_days)
                print(
                    "the committer lock is held, normally by the committer service, which runs "
                    f"lakehouse maintenance itself every {settings.maintenance_interval_s:.0f}s; "
                    f"trimmed the local DuckDB mirror only. mirror rows deleted: {n}"
                )
                return 0
            print(
                f"bronze rows deleted: {m.bronze_rows_deleted}, partitions compacted: "
                f"{m.compacted_partitions}, snapshots expired: {m.expired_snapshots}, "
                f"landing dirs deleted: {m.landing_dirs_deleted}, dlq dirs deleted: "
                f"{m.dlq_dirs_deleted}, mirror rows deleted: {m.mirror_rows_deleted}"
            )
        elif args.cmd == "backfill":
            b = backfill(settings, catalog, args.dt)
            print(
                f"backfilled {b.events} events from {b.files} files"
                if b.files
                else "nothing to backfill"
            )
        elif args.cmd == "replay-dlq":
            return _replay(settings, args)
    except CommitterLocked as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
