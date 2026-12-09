"""Iceberg catalog factory: SqlCatalog + local FS (Lite) or Lakekeeper REST + SeaweedFS (Full)."""

from __future__ import annotations

from pyiceberg.catalog import Catalog, load_catalog

from tracevault_lakehouse.settings import Settings


def get_catalog(settings: Settings) -> Catalog:
    if settings.lite:
        warehouse = settings.data_dir / "warehouse"
        warehouse.mkdir(parents=True, exist_ok=True)
        return load_catalog(
            "tracevault-lite",
            type="sql",
            uri=f"sqlite:///{settings.data_dir / 'catalog.db'}",
            warehouse=warehouse.as_uri(),
        )
    # No s3.endpoint here: Lakekeeper's table config overrides it (docs/versions.md, finding 2).
    return load_catalog(
        "tracevault-full",
        type="rest",
        uri=settings.lakekeeper_uri,
        warehouse=settings.warehouse,
        **{
            "s3.access-key-id": settings.s3_access_key,
            "s3.secret-access-key": settings.s3_secret_key,
            "s3.region": settings.s3_region,
        },
    )
