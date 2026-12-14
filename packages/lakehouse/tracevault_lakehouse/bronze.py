"""Bronze table definition (`bronze.raw_spans`) and ordered migrations.

The Iceberg schema here is the single source of truth for Bronze; the Arrow schema used for
appends is derived from it, so nullability and field IDs can never drift apart.
"""

from __future__ import annotations

from collections.abc import Callable

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    BooleanType,
    IntegerType,
    MapType,
    NestedField,
    StringType,
    TimestamptzType,
)

NAMESPACE = "bronze"
TABLE_NAME = "raw_spans"
IDENTIFIER = f"{NAMESPACE}.{TABLE_NAME}"
WATERMARK_PROPERTY = "tracevault.last_committed_at"
SCHEMA_VERSION_PROPERTY = "tracevault.migration"

_S, _I, _T, _B = StringType(), IntegerType(), TimestamptzType(), BooleanType()

# (name, type, required) in table order. IDs are assigned sequentially from 1.
_V1_COLUMNS: list[tuple[str, object, bool]] = [
    ("event_id", _S, True),
    ("schema_version", _I, True),
    ("trace_id", _S, True),
    ("span_id", _S, True),
    ("parent_span_id", _S, False),
    ("session_id", _S, False),
    ("agent_name", _S, True),
    ("span_type", _S, True),
    ("span_name", _S, True),
    ("provider", _S, False),
    ("model_name", _S, False),
    ("tool_name", _S, False),
    ("status", _S, True),
    ("attempt", _I, True),
    ("error_type", _S, False),
    ("error_message", _S, False),
    ("input_tokens", _I, False),
    ("output_tokens", _I, False),
    ("start_time", _T, True),
    ("end_time", _T, True),
    ("input_payload", _S, False),
    ("output_payload", _S, False),
    ("payload_truncated", _B, True),
    ("attributes", "map", False),
    ("environment", _S, True),
    ("sdk_version", _S, True),
    # Set by the pipeline, not by producers:
    ("ingested_at", _T, True),
    ("landing_file", _S, True),
    ("committed_at", _T, True),
]

PIPELINE_COLUMNS = {"ingested_at", "landing_file", "committed_at"}

# Added by migration 002 (contract schema_version 2). Optional: v1 rows read them as null.
V2_COLUMNS: list[tuple[str, object]] = [("cached_input_tokens", _I), ("reasoning_tokens", _I)]


def _build_schema_v1() -> Schema:
    fields: list[NestedField] = []
    next_id = 1
    for name, typ, required in _V1_COLUMNS:
        field_id = next_id
        next_id += 1
        if typ == "map":
            key_id, value_id = 1000, 1001  # nested IDs kept out of the top-level range
            typ = MapType(key_id, StringType(), value_id, StringType(), value_required=True)
        fields.append(NestedField(field_id, name, typ, required=required))  # type: ignore[arg-type]
    return Schema(*fields)


SCHEMA_V1 = _build_schema_v1()
START_TIME_FIELD_ID = SCHEMA_V1.find_field("start_time").field_id
PARTITION_SPEC = PartitionSpec(
    PartitionField(
        source_id=START_TIME_FIELD_ID, field_id=2000, transform=DayTransform(), name="start_day"
    )
)


def arrow_schema(table: Table) -> pa.Schema:
    """Arrow schema matching the table's *current* Iceberg schema (incl. nullability)."""
    return schema_to_pyarrow(table.schema(), include_field_ids=False)


# ---------------------------------------------------------------------------------------------
# Migrations: applied in order; the applied number is stored as a table property.
# ---------------------------------------------------------------------------------------------


def _m001_create(catalog: Catalog) -> Table:
    catalog.create_namespace_if_not_exists(NAMESPACE)
    return catalog.create_table(
        IDENTIFIER,
        schema=SCHEMA_V1,
        partition_spec=PARTITION_SPEC,
        properties={SCHEMA_VERSION_PROPERTY: "1", "format-version": "2"},
    )


def _m002_v2_token_breakdown(catalog: Catalog) -> Table:
    """Schema evolution, metadata only: no data file is rewritten; older rows read null."""
    table = catalog.load_table(IDENTIFIER)
    existing = {f.name for f in table.schema().fields}
    with table.update_schema() as update:
        for name, typ in V2_COLUMNS:
            if name not in existing:  # idempotent if a previous run died before the property
                update.add_column(name, typ)  # type: ignore[arg-type]
    return catalog.load_table(IDENTIFIER)


MIGRATIONS: list[Callable[[Catalog], Table]] = [_m001_create, _m002_v2_token_breakdown]


def migrate(catalog: Catalog) -> int:
    """Apply pending migrations. Returns the migration level after running."""
    if not catalog.table_exists(IDENTIFIER):
        table = MIGRATIONS[0](catalog)
    else:
        table = catalog.load_table(IDENTIFIER)
    level = int(table.properties.get(SCHEMA_VERSION_PROPERTY, "1"))
    for i in range(level, len(MIGRATIONS)):
        table = MIGRATIONS[i](catalog)
        with table.transaction() as tx:
            tx.set_properties({SCHEMA_VERSION_PROPERTY: str(i + 1)})
        level = i + 1
    return level
