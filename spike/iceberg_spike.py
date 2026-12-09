# /// script
# requires-python = ">=3.12"
# dependencies = [
#     # pyiceberg-core is required to write day()-partitioned tables (docs/versions.md)
#     "pyiceberg[pyarrow,sql-sqlite,pyiceberg-core]",
#     "duckdb",
# ]
# ///
"""Stage 0 integration spike: prove the riskiest integrations before building on them.

Checks (each prints PASS/FAIL):
  1. connect to the catalog (Lite: SqlCatalog + local FS; Full: Lakekeeper REST + SeaweedFS)
  2. create a table with a REQUIRED column, a map column and day(start_time) partitioning
  3. two appends carrying snapshot-summary properties (committer watermark pattern)
  4. pushed-down scan: committed_at > watermark returns only the second batch
  5. schema evolution: add v2 column, append, old rows read as null
  6. stream Bronze into DuckDB via to_arrow_batch_reader (no full materialization)
  7. retention delete by start_time
  8. report which maintenance APIs this PyIceberg version exposes

Usage: uv run spike/iceberg_spike.py --mode lite|full
"""

from __future__ import annotations

import argparse
import os
import sys
import traceback
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyiceberg
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import GreaterThan, LessThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    IntegerType,
    LongType,
    MapType,
    NestedField,
    StringType,
    TimestamptzType,
)

REPO = Path(__file__).resolve().parents[1]
NAMESPACE = "spike"
TABLE = f"{NAMESPACE}.raw_spans_spike"
results: list[tuple[str, bool, str]] = []


def check(name: str):
    def deco(fn):
        def run(*args, **kwargs):
            try:
                detail = fn(*args, **kwargs) or ""
                results.append((name, True, str(detail)))
                print(f"PASS  {name}  {detail}")
                return True
            except Exception as exc:
                results.append((name, False, f"{type(exc).__name__}: {exc}"))
                print(f"FAIL  {name}  {type(exc).__name__}: {exc}")
                traceback.print_exc(limit=3)
                return False

        return run

    return deco


def make_catalog(mode: str) -> Catalog:
    if mode == "lite":
        base = REPO / ".data" / "spike"
        (base / "warehouse").mkdir(parents=True, exist_ok=True)
        return load_catalog(
            "lite",
            type="sql",
            uri=f"sqlite:///{base / 'catalog.db'}",
            warehouse=(base / "warehouse").as_uri(),
        )
    return load_catalog(
        "full",
        type="rest",
        uri=os.environ.get("LAKEKEEPER_URI", "http://localhost:8181/catalog"),
        warehouse=os.environ.get("LAKEKEEPER_WAREHOUSE", "tracevault"),
        **{
            "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
            "s3.region": os.environ.get("S3_REGION", "us-east-1"),
            # No s3.endpoint here on purpose: Lakekeeper's table config overrides it anyway
            # (verified). The warehouse endpoint must resolve on the host (see infra/.env.example).
        },
    )


SCHEMA_V1 = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "trace_id", StringType(), required=False),
    NestedField(3, "start_time", TimestamptzType(), required=False),
    NestedField(4, "committed_at", TimestamptzType(), required=False),
    NestedField(5, "input_tokens", IntegerType(), required=False),
    NestedField(6, "landing_file", StringType(), required=False),
    NestedField(
        7,
        "attributes",
        MapType(
            key_id=8,
            key_type=StringType(),
            value_id=9,
            value_type=StringType(),
            value_required=False,
        ),
        required=False,
    ),
)


def arrow_batch(
    n: int, start: datetime, committed_at: datetime, landing: str, v2: bool = False
) -> pa.Table:
    fields = [
        pa.field("event_id", pa.string(), nullable=False),  # must match required=True
        pa.field("trace_id", pa.string()),
        pa.field("start_time", pa.timestamp("us", tz="UTC")),
        pa.field("committed_at", pa.timestamp("us", tz="UTC")),
        pa.field("input_tokens", pa.int32()),
        pa.field("landing_file", pa.string()),
        pa.field("attributes", pa.map_(pa.string(), pa.string())),
    ]
    data = {
        "event_id": [f"{landing}-{i}" for i in range(n)],
        "trace_id": [f"t{i // 7}" for i in range(n)],
        "start_time": [start + timedelta(minutes=i) for i in range(n)],
        "committed_at": [committed_at] * n,
        "input_tokens": [100 + i % 50 for i in range(n)],
        "landing_file": [landing] * n,
        "attributes": [[("k", str(i % 3))] for i in range(n)],
    }
    if v2:
        fields.append(pa.field("cached_input_tokens", pa.int64()))
        data["cached_input_tokens"] = [i % 10 for i in range(n)]
    return pa.Table.from_pydict(data, schema=pa.schema(fields))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["lite", "full"], required=True)
    mode = parser.parse_args().mode
    print(
        f"== spike mode={mode} pyiceberg={pyiceberg.__version__} "
        f"pyarrow={pa.__version__} duckdb={duckdb.__version__}"
    )

    state: dict = {}
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    c1 = datetime(2026, 1, 2, 0, 0, tzinfo=UTC)
    c2 = c1 + timedelta(seconds=30)

    @check("1 connect catalog")
    def s1():
        cat = make_catalog(mode)
        cat.create_namespace_if_not_exists(NAMESPACE)
        if cat.table_exists(TABLE):
            cat.drop_table(TABLE)
        state["cat"] = cat
        return f"namespaces={cat.list_namespaces()}"

    @check("2 create table (required col, map, day partition)")
    def s2():
        spec = PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="start_day")
        )
        tbl = state["cat"].create_table(TABLE, schema=SCHEMA_V1, partition_spec=spec)
        state["tbl"] = tbl
        return f"location={tbl.location()}"

    @check("3 two appends with snapshot-summary watermark")
    def s3():
        tbl = state["tbl"]
        tbl.append(
            arrow_batch(500, t0, c1, "landing-a"),
            snapshot_properties={"tracevault.last_committed_at": c1.isoformat()},
        )
        tbl.append(
            arrow_batch(500, t0 + timedelta(days=1), c2, "landing-b"),
            snapshot_properties={"tracevault.last_committed_at": c2.isoformat()},
        )
        tbl = state["cat"].load_table(TABLE)
        state["tbl"] = tbl
        summary = tbl.current_snapshot().summary
        wm = summary["tracevault.last_committed_at"]
        assert wm == c2.isoformat(), wm
        return f"snapshots={len(tbl.snapshots())} watermark={wm}"

    @check("4 pushed-down scan committed_at > watermark")
    def s4():
        n = (
            state["tbl"]
            .scan(row_filter=GreaterThan("committed_at", c1.isoformat()))
            .to_arrow()
            .num_rows
        )
        assert n == 500, n
        return f"rows={n}"

    @check("5 schema evolution (add v2 column, old rows null)")
    def s5():
        tbl = state["tbl"]
        with tbl.update_schema() as upd:
            upd.add_column("cached_input_tokens", LongType())
        tbl = state["cat"].load_table(TABLE)
        tbl.append(
            arrow_batch(
                100, t0 + timedelta(days=2), c2 + timedelta(seconds=30), "landing-c", v2=True
            )
        )
        tbl = state["cat"].load_table(TABLE)
        state["tbl"] = tbl
        con = duckdb.connect()
        con.register(
            "t", tbl.scan(selected_fields=("landing_file", "cached_input_tokens")).to_arrow()
        )
        nulls, non_nulls = con.execute(
            "SELECT count(*) FILTER (cached_input_tokens IS NULL), "
            "count(*) FILTER (cached_input_tokens IS NOT NULL) FROM t"
        ).fetchone()
        assert (nulls, non_nulls) == (1000, 100), (nulls, non_nulls)
        return f"old_rows_null={nulls} v2_rows={non_nulls}"

    @check("6 stream Bronze -> DuckDB via to_arrow_batch_reader")
    def s6():
        con = duckdb.connect()
        con.register("reader", state["tbl"].scan().to_arrow_batch_reader())
        con.execute("CREATE TABLE bronze_mirror AS SELECT * FROM reader")
        n, days = con.execute(
            "SELECT count(*), count(DISTINCT CAST(start_time AS DATE)) FROM bronze_mirror"
        ).fetchone()
        assert n == 1100, n
        return f"rows={n} distinct_days={days}"

    @check("7 retention delete by start_time")
    def s7():
        tbl = state["tbl"]
        cutoff = (t0 + timedelta(days=1)).isoformat()
        tbl.delete(delete_filter=LessThan("start_time", cutoff))
        tbl = state["cat"].load_table(TABLE)
        n = tbl.scan().to_arrow().num_rows
        assert n == 600, n
        return f"rows_after_delete={n}"

    @check("8 maintenance APIs available")
    def s8():
        tbl = state["cat"].load_table(TABLE)
        found = {
            "table.maintenance": hasattr(tbl, "maintenance"),
            "maintenance.expire_snapshots": hasattr(
                getattr(tbl, "maintenance", None), "expire_snapshots"
            ),
            "table.inspect": hasattr(tbl, "inspect"),
        }
        return found

    for step in (s1, s2, s3, s4, s5, s6, s7, s8):
        if not step() and step in (s1, s2):
            break

    failed = [r for r in results if not r[1]]
    print(f"\n== {len(results) - len(failed)}/{len(results)} checks passed (mode={mode})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
