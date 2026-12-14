"""Where the pipeline finds the dbt project and writes the web export (env-overridable)."""

from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]


def dbt_project_dir() -> Path:
    return Path(os.environ.get("TRACEVAULT_DBT_PROJECT_DIR", REPO_ROOT / "packages" / "transform"))


def dbt_target_path() -> Path:
    """dbt's target/ (manifest.json lives here). DBT_TARGET_PATH is dbt's own variable."""
    return Path(os.environ.get("DBT_TARGET_PATH", dbt_project_dir() / "target"))


def export_dir() -> Path:
    return Path(
        os.environ.get("TRACEVAULT_EXPORT_DIR", REPO_ROOT / "apps" / "web" / "public" / "data")
    )
