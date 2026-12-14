"""A Lite pipeline in a tmp dir, driven step by step: simulate -> land -> commit -> load -> dbt.

Everything runs in-process except dbt, which runs as a subprocess with its own target/ and
log dirs, so tests never touch the repo's .data/ or packages/transform/target/.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tracevault_ingest.committer import commit_drain
from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.bronze import migrate
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.loader import load_bronze
from tracevault_lakehouse.settings import Settings
from tracevault_sim import cli as sim_cli

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "packages" / "transform"
DBT = Path(sys.executable).with_name("dbt")


class Pipeline:
    def __init__(self, settings: Settings, work: Path) -> None:
        self.settings = settings
        self.work = work
        self.catalog = get_catalog(settings)
        migrate(self.catalog)

    @property
    def db(self) -> Path:
        return self.settings.duckdb_path

    def simulate(self, start: date, days: int, traces_per_day: int | None = None) -> None:
        argv = ["--start", start.isoformat(), "--days", str(days)]
        if traces_per_day is not None:
            argv += ["--traces-per-day", str(traces_per_day)]
        assert sim_cli.main(argv) == 0

    def deliver(self, events: list[dict[str, Any]], now: datetime | None = None) -> None:
        body = json.dumps({"events": events}, default=str).encode()
        assert process_batch(body, self.settings, now=now or datetime.now(UTC)).accepted == len(
            events
        )

    def commit(self) -> None:
        commit_drain(self.settings, self.catalog)

    def load(self) -> None:
        with duckdb.connect(str(self.db), config={"TimeZone": "UTC"}) as con:
            load_bronze(self.catalog, con)

    def dbt(self, *args: str, db: Path | None = None) -> str:
        env = {
            **os.environ,
            "TRACEVAULT_MODE": "lite",
            "TRACEVAULT_DUCKDB_PATH": str(db or self.db),
            "DBT_TARGET_PATH": str(self.work / "dbt-target"),
            "DBT_LOG_PATH": str(self.work / "dbt-logs"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
        cmd = [str(DBT), *args, "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT)]
        # cwd=REPO: dbt-duckdb resolves the seed CSV path relative to the working directory.
        proc = subprocess.run(cmd, cwd=REPO, env=env, capture_output=True, text=True)
        assert proc.returncode == 0, f"dbt {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}"
        return proc.stdout

    def labels(self) -> list[dict[str, Any]]:
        files = sorted((self.settings.data_dir / "sim" / "labels").glob("*.json"))
        return [json.loads(p.read_text()) for p in files]


@pytest.fixture
def pipeline(lite_env: Settings, tmp_path: Path) -> Pipeline:
    return Pipeline(lite_env, tmp_path)
