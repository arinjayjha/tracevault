"""The Pydantic contract, the Iceberg schema and the Arrow schema must agree (plan §6)."""

from __future__ import annotations

import types
from datetime import datetime
from enum import Enum
from typing import Any, Union, get_args, get_origin

import pyarrow as pa
import pytest
from pydantic import AwareDatetime
from pyiceberg.types import (
    BooleanType,
    IntegerType,
    MapType,
    StringType,
    TimestamptzType,
)

from tracevault_contracts import SpanEventV1, SpanEventV2
from tracevault_lakehouse.bronze import (
    IDENTIFIER,
    MIGRATIONS,
    PIPELINE_COLUMNS,
    SCHEMA_V1,
    SCHEMA_VERSION_PROPERTY,
    arrow_schema,
    migrate,
)
from tracevault_lakehouse.catalog import get_catalog


@pytest.fixture
def table(lite_env):
    catalog = get_catalog(lite_env)
    assert migrate(catalog) == len(MIGRATIONS)
    return catalog.load_table(IDENTIFIER)


def _base(annotation: Any) -> tuple[Any, bool]:
    """(non-None type, nullable) for `X | None`, `Annotated[X, ...]`, `Literal[...]`."""
    nullable = False
    if get_origin(annotation) in (Union, types.UnionType):
        args = [a for a in get_args(annotation) if a is not type(None)]
        nullable = len(args) < len(get_args(annotation))
        annotation = args[0]
    while hasattr(annotation, "__metadata__"):  # Annotated
        annotation = annotation.__origin__
    if str(get_origin(annotation)) == "typing.Literal":
        annotation = type(get_args(annotation)[0])
    return annotation, nullable


EXPECTED_ICEBERG = {
    int: IntegerType,
    str: StringType,
    bool: BooleanType,
    datetime: TimestamptzType,
    AwareDatetime: TimestamptzType,
}


OPTIONAL_THOUGH_NEVER_NULL = {"attributes"}


def test_every_contract_field_is_a_bronze_column_with_the_same_type_and_nullability(table):
    schema = table.schema()
    for name, field in SpanEventV2.model_fields.items():
        col = schema.find_field(name)
        py_type, nullable = _base(field.annotation)
        if issubclass(py_type, Enum):
            py_type = str  # enums are stored as strings, checked in dbt with accepted_values
        if get_origin(py_type) is dict or py_type is dict:
            assert isinstance(col.field_type, MapType), name
        else:
            assert isinstance(col.field_type, EXPECTED_ICEBERG[py_type]), name
        # A field that accepts None must be optional in Bronze, or the append would fail.
        # A field that never is None (attempt=1, payload_truncated=False) is required, except
        # `attributes`: created optional in 001, and Iceberg can't tighten optional -> required.
        if name in OPTIONAL_THOUGH_NEVER_NULL:
            assert not col.required, name
        else:
            assert col.required == (not nullable), name


def test_bronze_has_exactly_the_contract_plus_pipeline_columns(table):
    names = {f.name for f in table.schema().fields}
    assert names == set(SpanEventV2.model_fields) | PIPELINE_COLUMNS
    assert set(SpanEventV1.model_fields) < set(SpanEventV2.model_fields)


def test_arrow_schema_matches_iceberg_names_order_and_nullability(table):
    arrow = arrow_schema(table)
    iceberg = table.schema().fields
    assert arrow.names == [f.name for f in iceberg]
    for af, f in zip(arrow, iceberg, strict=True):
        assert af.nullable == (not f.required), f.name
    assert arrow.field("start_time").type == pa.timestamp("us", tz="UTC")


def test_v2_columns_arrive_by_migration_without_rewriting_v1(lite_env):
    """001 creates the v1 table; 002 evolves it. Field IDs of v1 columns never change."""
    catalog = get_catalog(lite_env)
    MIGRATIONS[0](catalog)
    v1 = catalog.load_table(IDENTIFIER)
    assert {f.name for f in v1.schema().fields} == {f.name for f in SCHEMA_V1.fields}
    assert v1.properties[SCHEMA_VERSION_PROPERTY] == "1"

    assert migrate(catalog) == 2
    v2 = catalog.load_table(IDENTIFIER)
    for f in SCHEMA_V1.fields:
        assert v2.schema().find_field(f.name).field_id == f.field_id
    assert not v2.schema().find_field("cached_input_tokens").required
    assert migrate(catalog) == 2  # idempotent
