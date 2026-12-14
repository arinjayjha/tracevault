"""tracevault-sim: generate seeded synthetic traffic and deliver it.

  tracevault-sim --start 2026-01-15 --end 2026-01-15 --dry-run   # print hashes only
  tracevault-sim --days 30                                       # 30 days ending yesterday (UTC)
  tracevault-sim --days 1 --mode http --endpoint http://localhost:8000 --api-key dev-key

Modes:
  direct  call the gateway's process_batch() in-process (no server; what the daily refresh uses)
  http    POST each body to a running gateway, retrying transient failures like the SDK does

Both send the exact same request bodies, chaos included, and write the day's ground-truth labels
to $TRACEVAULT_DATA_DIR/sim/labels/dt=YYYY-MM-DD.json (not in --dry-run).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from tracevault_sdk.transport import HttpTransport, RetryPolicy, TransportError
from tracevault_sim.generate import DayResult, generate_day
from tracevault_sim.scenarios import DEFAULT_SEED, TRACES_PER_DAY


def _dates(args: argparse.Namespace) -> list[date]:
    if args.start is None and args.end is not None:
        raise SystemExit("--end needs --start")
    if args.start is None:
        yesterday = datetime.now(UTC).date() - timedelta(days=1)
        days = args.days or 1
        return [yesterday - timedelta(days=days - 1 - i) for i in range(days)]
    start = date.fromisoformat(args.start)
    if args.end is not None:
        if args.days is not None:
            raise SystemExit("use either --end or --days, not both")
        end = date.fromisoformat(args.end)
    else:
        end = start + timedelta(days=(args.days or 1) - 1)
    if end < start:
        raise SystemExit("--end is before --start")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def land_direct(day: DayResult) -> int:
    """Deliver a day's bodies through the gateway's process_batch() in-process; returns accepted."""
    from tracevault_ingest.processing import process_batch  # server-side code: import lazily
    from tracevault_lakehouse.settings import load_settings

    settings = load_settings()
    return sum(process_batch(body, settings, now=at).accepted for body, at in day.deliveries)


def _send_http(day: DayResult, transport: HttpTransport, policy: RetryPolicy) -> int:
    rng = random.Random()
    accepted = 0
    for body, _ in day.deliveries:
        attempt = 0
        while True:
            attempt += 1
            try:
                accepted += int(transport.post_body(body).get("accepted", 0))
                break
            except TransportError as exc:
                if not exc.retryable or attempt > policy.max_retries:
                    raise
                time.sleep(policy.delay(attempt, exc.retry_after, rng))
    return accepted


def write_labels(day: DayResult) -> Path:
    """Write the day's ground-truth labels under $TRACEVAULT_DATA_DIR/sim/labels/."""
    from tracevault_lakehouse.settings import load_settings

    out = load_settings().data_dir / "sim" / "labels" / f"dt={day.date.isoformat()}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(day.labels, indent=2, sort_keys=True) + "\n")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tracevault-sim", description=__doc__.split("\n")[0])
    parser.add_argument("--start", help="first day (YYYY-MM-DD); default: yesterday - days + 1")
    parser.add_argument("--end", help="last day, inclusive (default: start + days - 1)")
    parser.add_argument("--days", type=int, help="number of days (default 1)")
    parser.add_argument("--traces-per-day", type=int, default=TRACES_PER_DAY)
    parser.add_argument("--seed", default=DEFAULT_SEED)
    parser.add_argument("--mode", choices=("direct", "http"), default="direct")
    parser.add_argument("--endpoint", default="http://localhost:8000")
    parser.add_argument("--api-key", default="dev-key")
    parser.add_argument("--dry-run", action="store_true", help="generate and print hashes only")
    args = parser.parse_args(argv)

    transport = HttpTransport(args.endpoint, args.api_key) if args.mode == "http" else None
    policy = RetryPolicy()
    combined = hashlib.sha256()
    totals = {"traces": 0, "spans": 0, "accepted": 0, "dlq": 0}
    try:
        for d in _dates(args):
            day = generate_day(d, traces_per_day=args.traces_per_day, seed=args.seed)
            labels = day.labels
            combined.update(day.digest.encode())
            line = (
                f"{d}  traces={labels['traces']:>5}  spans={labels['spans']:>6}  "
                f"bodies={labels['bodies']:>4}  expected_accepted={labels['expected_accepted']:>6}"
                f"  expected_dlq={labels['expected_dlq_records']:>4}  sha256={day.digest}"
            )
            if not args.dry_run:
                accepted = (
                    land_direct(day) if transport is None else _send_http(day, transport, policy)
                )
                write_labels(day)
                line += f"  accepted={accepted}"
                if accepted != labels["expected_accepted"]:
                    line += "  (MISMATCH)"
                totals["accepted"] += accepted
            print(line, flush=True)
            totals["traces"] += labels["traces"]
            totals["spans"] += labels["spans"]
            totals["dlq"] += labels["expected_dlq_records"]
    except TransportError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        if transport is not None:
            transport.close()

    print(
        f"total  traces={totals['traces']}  spans={totals['spans']}  "
        f"expected_dlq={totals['dlq']}  sha256={combined.hexdigest()}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
