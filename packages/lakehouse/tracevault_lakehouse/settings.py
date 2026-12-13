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
    s3_endpoint: str  # used by fsspec (landing, DLQ); Iceberg data uses Lakekeeper's endpoint
    # Committer
    max_events_per_cycle: int
    commit_interval_s: float  # service mode: seconds between cycles
    maintenance_interval_s: float  # service mode: seconds between maintenance runs; 0 = off
    pg_dsn: str  # Full mode: Postgres used for the single-committer advisory lock
    # Gateway backpressure: 429 once landing/pending holds too many files or too old a file
    backpressure_max_files: int
    backpressure_max_age_s: float
    backpressure_cache_s: float  # how long one pending/ listing is reused

    @property
    def lite(self) -> bool:
        return self.mode == "lite"


def configure_object_store(settings: Settings) -> None:
    """Default s3fs options for every `s3://` URL opened through fsspec (landing, DLQ).

    - No listing cache: the committer and the backlog monitor must see new files immediately.
    - Checksums only when required: recent botocore adds CRC checksums that S3-compatible
      stores may reject (docs/versions.md, finding 6).
    """
    import fsspec

    fsspec.config.conf["s3"] = {
        "key": settings.s3_access_key,
        "secret": settings.s3_secret_key,
        "endpoint_url": settings.s3_endpoint,
        "client_kwargs": {"region_name": settings.s3_region},
        "config_kwargs": {
            "request_checksum_calculation": "when_required",
            "response_checksum_validation": "when_required",
            "s3": {"addressing_style": "path"},
        },
        "use_listings_cache": False,
    }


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
    settings = Settings(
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
        s3_endpoint=os.environ.get("TRACEVAULT_S3_ENDPOINT", "http://localhost:8333"),
        max_events_per_cycle=int(os.environ.get("TRACEVAULT_MAX_EVENTS_PER_CYCLE", "50000")),
        commit_interval_s=float(os.environ.get("TRACEVAULT_COMMIT_INTERVAL_S", "30")),
        maintenance_interval_s=float(
            os.environ.get("TRACEVAULT_MAINTENANCE_INTERVAL_S", str(24 * 3600))
        ),
        pg_dsn=os.environ.get(
            "TRACEVAULT_PG_DSN", "postgresql://postgres:postgres-local@localhost:5433/postgres"
        ),
        backpressure_max_files=int(os.environ.get("TRACEVAULT_BACKPRESSURE_MAX_FILES", "5000")),
        backpressure_max_age_s=float(os.environ.get("TRACEVAULT_BACKPRESSURE_MAX_AGE_S", "900")),
        backpressure_cache_s=float(os.environ.get("TRACEVAULT_BACKPRESSURE_CACHE_S", "5")),
    )
    if not settings.lite:
        configure_object_store(settings)
    return settings
