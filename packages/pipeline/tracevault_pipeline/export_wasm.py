"""Export Gold (and the pipeline-run log) to ZSTD Parquet for the web app (plan §6, Stage 5).

  tracevault-pipeline export --out apps/web/public/data

Each table becomes `<view>.<sha256[:12]>.parquet` (content-hashed, so browsers and the CDN can
cache them forever) plus a `manifest.json` that maps the dashboard's stable view names to the
files. Files are written to a staging dir first; if the total is over the 15 MB budget the run
fails and the previous export is left untouched.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

BUDGET_BYTES = 15 * 1024 * 1024

# view name (stable, used by the web app) -> warehouse table
TABLES: dict[str, str] = {
    "kpis": "gold.gold_kpis",
    "traces": "gold.gold_traces_summary",
    "trace_spans": "gold.gold_trace_spans",
    "hourly_metrics": "gold.gold_hourly_metrics",
    "tool_reliability": "gold.gold_tool_reliability",
    "anomalies": "gold.gold_anomalies",
    "pipeline_runs": "ops.pipeline_runs",
}
OPTIONAL = {"pipeline_runs"}  # absent when Gold was built without the pipeline (e.g. `make dbt`)


class ExportBudgetExceeded(RuntimeError):
    pass


@dataclass(frozen=True)
class ExportedFile:
    view: str
    table: str
    file: str
    rows: int
    bytes: int
    uncompressed_bytes: int

    @property
    def compression_ratio(self) -> float:
        return self.uncompressed_bytes / self.bytes if self.bytes else 0.0


@dataclass(frozen=True)
class ExportResult:
    out_dir: Path
    files: list[ExportedFile]
    total_bytes: int
    data_through: str | None

    def report(self) -> str:
        lines = [
            f"{f.view:16s} {f.rows:>8} rows {f.bytes:>10} bytes "
            f"(x{f.compression_ratio:.1f} vs uncompressed)  {f.file}"
            for f in self.files
        ]
        lines.append(f"total {self.total_bytes} bytes (budget {BUDGET_BYTES})")
        return "\n".join(lines)


def git_sha() -> str | None:
    sha = os.environ.get("GITHUB_SHA")
    if sha:
        return sha[:7]
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], text=True, stderr=subprocess.DEVNULL
        )
        return out.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    row = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, name],
    ).fetchone()
    return bool(row and row[0])


def export_gold(
    db_path: Path,
    out: Path,
    *,
    budget_bytes: int = BUDGET_BYTES,
    log: Callable[[str], None] = print,
) -> ExportResult:
    out.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".export-", dir=out))
    try:
        files: list[ExportedFile] = []
        with duckdb.connect(str(db_path), read_only=True, config={"TimeZone": "UTC"}) as con:
            for view, table in TABLES.items():
                if not _exists(con, table):
                    if view in OPTIONAL:
                        continue
                    raise RuntimeError(f"{table} does not exist: run dbt build first")
                tmp = staging / f"{view}.parquet"
                con.execute(
                    f"COPY (SELECT * FROM {table}) TO '{tmp}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)"
                )
                digest = hashlib.sha256(tmp.read_bytes()).hexdigest()[:12]
                final = tmp.with_name(f"{view}.{digest}.parquet")
                tmp.rename(final)
                rows_row = con.execute(f"SELECT count(*) FROM {table}").fetchone()
                meta = con.execute(
                    "SELECT coalesce(sum(total_uncompressed_size), 0) "
                    f"FROM parquet_metadata('{final}')"
                ).fetchone()
                files.append(
                    ExportedFile(
                        view=view,
                        table=table,
                        file=final.name,
                        rows=int(rows_row[0]) if rows_row else 0,
                        bytes=final.stat().st_size,
                        uncompressed_bytes=int(meta[0]) if meta else 0,
                    )
                )
            through = con.execute("SELECT max(data_through) FROM gold.gold_kpis").fetchone()
        data_through = through[0].isoformat() if through and through[0] else None

        total = sum(f.bytes for f in files)
        result = ExportResult(out, files, total, data_through)
        if total > budget_bytes:
            raise ExportBudgetExceeded(
                f"Gold export is {total} bytes, over the {budget_bytes}-byte budget\n"
                + result.report()
            )

        for f in files:
            shutil.move(staging / f.file, out / f.file)
        manifest = {
            "generated_at": datetime.now(UTC).isoformat(),
            "data_through": data_through,
            "git_sha": git_sha(),
            "total_bytes": total,
            "budget_bytes": budget_bytes,
            "files": {f.view: {k: v for k, v in asdict(f).items() if k != "view"} for f in files},
        }
        tmp_manifest = staging / "manifest.json"
        tmp_manifest.write_text(json.dumps(manifest, indent=2) + "\n")
        tmp_manifest.replace(out / "manifest.json")  # atomic: readers see old or new, never half
        keep = {f.file for f in files}
        for old in out.glob("*.parquet"):
            if old.name not in keep:
                old.unlink()
        log(result.report())
        return result
    finally:
        shutil.rmtree(staging, ignore_errors=True)
