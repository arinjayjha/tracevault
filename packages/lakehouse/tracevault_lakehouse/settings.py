"""Runtime settings, read from environment variables. Lite mode is the default (no Docker)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _repo_root() -> Path:
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / ".git").exists() or (parent / "Makefile").exists():
            return parent
    return Path.cwd()


@dataclass(frozen=True)
class Settings:
    mode: str  # "lite" | "full"
    data_dir: Path  # Lite: landing, DLQ, Iceberg warehouse, SQLite catalog
    duckdb_path: Path
    landing_root: str  # fsspec URL
    dlq_root: str
    # Full mode
    lakekeeper_uri: str
    warehouse: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    # Committer
    max_events_per_cycle: int

    @property
    def lite(self) -> bool:
        return self.mode == "lite"


def load_settings() -> Settings:
    mode = os.environ.get("TRACEVAULT_MODE", "lite")
    if mode not in ("lite", "full"):
        raise ValueError(f"TRACEVAULT_MODE must be 'lite' or 'full', got {mode!r}")
    data_dir = Path(os.environ.get("TRACEVAULT_DATA_DIR", _repo_root() / ".data")).resolve()
    if mode == "lite":
        landing_root = (data_dir / "landing").as_uri()
        dlq_root = (data_dir / "dlq").as_uri()
    else:
        landing_root = os.environ.get("TRACEVAULT_LANDING_ROOT", "s3://lakehouse/landing")
        dlq_root = os.environ.get("TRACEVAULT_DLQ_ROOT", "s3://dlq")
    return Settings(
        mode=mode,
        data_dir=data_dir,
        duckdb_path=Path(os.environ.get("TRACEVAULT_DUCKDB_PATH", data_dir / "warehouse.duckdb")),
        landing_root=landing_root,
        dlq_root=dlq_root,
        lakekeeper_uri=os.environ.get("LAKEKEEPER_URI", "http://localhost:8181/catalog"),
        warehouse=os.environ.get("LAKEKEEPER_WAREHOUSE", "tracevault"),
        s3_access_key=os.environ.get("S3_ACCESS_KEY", ""),
        s3_secret_key=os.environ.get("S3_SECRET_KEY", ""),
        s3_region=os.environ.get("S3_REGION", "us-east-1"),
        max_events_per_cycle=int(os.environ.get("TRACEVAULT_MAX_EVENTS_PER_CYCLE", "50000")),
    )
