"""Export Gold tables to ZSTD Parquet with content-hashed names + manifest.json for the web app.

uv run python packages/transform/scripts/export_wasm.py --out apps/web/public/data
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

BUDGET_BYTES = 15 * 1024 * 1024
TABLES = {"kpis": "gold.gold_kpis"}


def git_sha() -> str | None:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--db", default=os.environ.get("TRACEVAULT_DUCKDB_PATH", ".data/warehouse.duckdb")
    )
    parser.add_argument("--out", default="apps/web/public/data")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob("*.parquet"):
        old.unlink()

    files: dict[str, dict[str, Any]] = {}
    with duckdb.connect(args.db, read_only=True, config={"TimeZone": "UTC"}) as con:
        for name, table in TABLES.items():
            tmp = out / f"{name}.tmp.parquet"
            con.execute(
                f"COPY (SELECT * FROM {table}) TO '{tmp}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)"
            )
            digest = hashlib.sha256(tmp.read_bytes()).hexdigest()[:12]
            final = out / f"{name}.{digest}.parquet"
            tmp.rename(final)
            rows = con.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]
            files[name] = {"file": final.name, "rows": rows, "bytes": final.stat().st_size}
        data_through = con.execute("SELECT max(end_time) FROM silver.stg_spans").fetchall()[0][0]

    total = sum(f["bytes"] for f in files.values())
    manifest = {
        "generated_at": datetime.now(UTC).isoformat(),
        "data_through": data_through.isoformat() if data_through else None,
        "git_sha": git_sha(),
        "total_bytes": total,
        "files": files,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for name, f in files.items():
        print(f"{name:12s} {f['rows']:>8} rows {f['bytes']:>10} bytes  {f['file']}")
    print(f"total {total} bytes (budget {BUDGET_BYTES})")
    if total > BUDGET_BYTES:
        print("ERROR: Gold export exceeds the 15 MB budget", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
