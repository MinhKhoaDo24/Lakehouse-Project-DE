from __future__ import annotations

import argparse
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

import oracledb
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType, DecimalType, NestedField, StringType, TimestampType, TimestamptzType,
)
ORACLE_USER = "lakehouse"
ORACLE_PASSWORD = "Lakehouse@123"
ORACLE_DSN = "34.101.222.83:1521/FREEPDB1"

ORACLE_ORDERS_TABLE = "ORDERS_TEST"
ORACLE_LINEITEM_TABLE = "LINEITEM_TEST"

ICEBERG_CATALOG = "polaris"
LOG = logging.getLogger("oracle_bronze")
D38 = DecimalType(38, 0)
D15 = DecimalType(15, 2)
STR = StringType()
TS = TimestampType()

# Keep ORDERS nullability compatible with the original user's orders script.
ORDERS_SOURCE = (
    ("o_orderkey", D38, False),
    ("o_custkey", D38, False),
    ("o_orderstatus", STR, False),
    ("o_totalprice", D15, False),
    ("o_orderdate", TS, False),
    ("o_orderpriority", STR, False),
    ("o_clerk", STR, False),
    ("o_shippriority", D38, False),
    ("o_comment", STR, False),
)
LINEITEM_SOURCE = (
    ("l_orderkey", D38, True),
    ("l_partkey", D38, True),
    ("l_suppkey", D38, True),
    ("l_linenumber", D38, True),
    ("l_quantity", D15, True),
    ("l_extendedprice", D15, True),
    ("l_discount", D15, True),
    ("l_tax", D15, True),
    ("l_returnflag", STR, True),
    ("l_linestatus", STR, True),
    ("l_shipdate", TS, True),
    ("l_commitdate", TS, True),
    ("l_receiptdate", TS, True),
    ("l_shipinstruct", STR, True),
    ("l_shipmode", STR, True),
    ("l_comment", STR, True),
)


def make_schema(columns: tuple) -> Schema:
    fields = [
        NestedField(i, name, ty, required=required)
        for i, (name, ty, required) in enumerate(columns, start=1)
    ]
    offset = len(fields)
    fields.extend([
        NestedField(offset + 1, "order_date", DateType(), required=True),
        NestedField(offset + 2, "_ingested_at", TimestamptzType(), required=True),
        NestedField(offset + 3, "_batch_id", StringType(), required=True),
    ])
    return Schema(*fields)


@dataclass(frozen=True)
class TableConfig:
    kind: str
    oracle_table: str
    oracle_orders_table: str
    iceberg_table: str
    columns: tuple


# Oracle table names are interpolated into SQL; keep identifier safety check.
def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_$#]*", value):
        raise ValueError(f"Invalid unquoted Oracle identifier: {value!r}")
    return value.upper()


def config(kind: str) -> TableConfig:
    if kind == "orders":
        return TableConfig(kind, identifier(ORACLE_ORDERS_TABLE),
                           identifier(ORACLE_ORDERS_TABLE),
                           "bronze.orders", ORDERS_SOURCE)
    if kind == "lineitem":
        return TableConfig(kind, identifier(ORACLE_LINEITEM_TABLE),
                           identifier(ORACLE_ORDERS_TABLE),
                           "bronze.lineitem", LINEITEM_SOURCE)
    raise ValueError(kind)


def partition_spec(schema: Schema) -> PartitionSpec:
    return PartitionSpec(PartitionField(
        source_id=schema.find_field("order_date").field_id,
        field_id=1000,
        transform=IdentityTransform(),
        name="order_date",
    ))


def ensure_table(cfg: TableConfig):
    catalog = load_catalog(ICEBERG_CATALOG)
    catalog.create_namespace_if_not_exists("bronze")
    schema = make_schema(cfg.columns)
    catalog.create_table_if_not_exists(
        identifier=cfg.iceberg_table,
        schema=schema,
        partition_spec=partition_spec(schema),
        properties={
            "format-version": "2",
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "zstd",
            "write.target-file-size-bytes": "268435456",
        },
    )
    table = catalog.load_table(cfg.iceberg_table)
    validate_table(table, schema)
    return table


def validate_table(table, expected: Schema) -> None:
    actual = table.schema()
    actual_fields = {f.name: f for f in actual.fields}
    expected_names = {f.name for f in expected.fields}
    if set(actual_fields) != expected_names:
        raise ValueError(
            f"Iceberg schema columns differ. Actual={sorted(actual_fields)} "
            f"expected={sorted(expected_names)}. Migrate explicitly; do not auto-recreate."
        )
    for e in expected.fields:
        a = actual_fields[e.name]
        if (a.field_type, a.required) != (e.field_type, e.required):
            raise ValueError(f"Schema mismatch for {e.name}: {a} vs {e}")
    sf = table.spec().fields
    if (len(sf) != 1 or sf[0].source_id != actual.find_field("order_date").field_id
            or not isinstance(sf[0].transform, IdentityTransform)):
        raise ValueError("Expected exactly one identity order_date partition; migrate table first")
    if table.properties.get("write.format.default", "parquet").lower() != "parquet":
        raise ValueError("Expected Parquet data format")


def source_tables_sql(cfg: TableConfig, source_scn: int | None):
    def table_ref(table_name: str, alias: str) -> str:
        scn = " AS OF SCN :source_scn" if source_scn is not None else ""
        return f"{table_name}{scn} {alias}"
    if cfg.kind == "orders":
        frm = table_ref(cfg.oracle_table, "o")
        predicate = "o.O_ORDERDATE >= :start_dt AND o.O_ORDERDATE < :end_dt"
    else:
        frm = (f"{table_ref(cfg.oracle_table, 'l')} JOIN "
               f"{table_ref(cfg.oracle_orders_table, 'o')} "
               "ON l.L_ORDERKEY = o.O_ORDERKEY")
        predicate = "o.O_ORDERDATE >= :start_dt AND o.O_ORDERDATE < :end_dt"
    return frm, predicate


def queries(cfg: TableConfig, source_scn: int | None):
    frm, predicate = source_tables_sql(cfg, source_scn)
    alias = "o" if cfg.kind == "orders" else "l"
    select_cols = ", ".join(f"{alias}.{name.upper()}" for name, _, _ in cfg.columns)
    return (f"SELECT {select_cols} FROM {frm} WHERE {predicate}",
            f"SELECT COUNT(*) FROM {frm} WHERE {predicate}")


def fetch_schema_for(table, cfg: TableConfig) -> pa.Schema:
    table_arrow = table.schema().as_arrow()
    return pa.schema([
        pa.field(name.upper(), table_arrow.field(name).type)
        for name, _, _ in cfg.columns
    ])


def make_arrow_table(raw: pa.Table, target: pa.Schema, cfg: TableConfig,
                     batch_date: date, ingested_at: datetime, batch_id: str) -> pa.Table:
    lower = [name.lower() for name in raw.column_names]
    expected_source = [name for name, _, _ in cfg.columns]
    if lower != expected_source:
        raise ValueError(f"Unexpected Oracle projection: {lower} != {expected_source}")
    src = raw.rename_columns(lower)
    n = src.num_rows
    arrays = []
    for field in target:
        name = field.name
        if name in expected_source:
            col = src[name]
            if pa.types.is_decimal(field.type) and pa.types.is_floating(col.type):
                raise TypeError(f"Unsafe floating -> decimal conversion: {name}")
            arr = col.cast(field.type, safe=True)
        elif name == "order_date":
            arr = pa.repeat(pa.scalar(batch_date, type=field.type), n)
        elif name == "_ingested_at":
            arr = pa.repeat(pa.scalar(ingested_at, type=field.type), n)
        elif name == "_batch_id":
            arr = pa.repeat(pa.scalar(batch_id, type=field.type), n)
        else:
            raise ValueError(f"Unexpected Iceberg field: {name}")
        if not field.nullable and arr.null_count:
            raise ValueError(f"Non-nullable column {name} contains {arr.null_count} NULLs")
        arrays.append(arr)
    result = pa.Table.from_arrays(arrays, schema=target)
    return result


def parse_date(s: str) -> date:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD")
    return date.fromisoformat(s)


def run(args) -> None:
    if min(args.fetch_rows, args.flush_rows, args.flush_mib) <= 0:
        raise ValueError("All batching options must be >0")
    if args.source_scn is not None and args.source_scn <= 0:
        raise ValueError("source-scn must be >0")
    user = ORACLE_USER
    password = ORACLE_PASSWORD
    dsn = ORACLE_DSN
    cfg = config(args.table)
    table = ensure_table(cfg)
    start = datetime.combine(args.batch_date, time.min)
    end = start + timedelta(days=1)
    stmt, count_stmt = queries(cfg, args.source_scn)
    binds = {"start_dt": start, "end_dt": end}
    if args.source_scn is not None:
        binds["source_scn"] = args.source_scn
    batch_id = args.batch_id or str(uuid.uuid4())
    ingested_at = datetime.now(timezone.utc)
    props = {
        "pipeline.batch_id": batch_id,
        "pipeline.batch_date": args.batch_date.isoformat(),
        "pipeline.mode": "business_day_filtered_overwrite",
        "pipeline.source_scn": str(args.source_scn) if args.source_scn else "none",
    }
    target_arrow = table.schema().as_arrow()
    request_arrow = fetch_schema_for(table, cfg)
    filt = EqualTo("order_date", args.batch_date)
    rows, buffered_rows, buffered_bytes = 0, 0, 0
    chunks = []
    first = True

    def flush(tx):
        nonlocal first, buffered_rows, buffered_bytes
        if not chunks:
            return
        batch = pa.concat_tables(chunks)
        if first:
            tx.overwrite(batch, overwrite_filter=filt, snapshot_properties=props)
            first = False
        else:
            tx.append(batch, snapshot_properties=props)
        LOG.info("STAGED table=%s rows=%d bytes=%d", cfg.kind, batch.num_rows, batch.nbytes)
        chunks.clear()
        buffered_rows = 0
        buffered_bytes = 0

    LOG.info("START table=%s batch_date=%s batch_id=%s source_scn=%s",
             cfg.kind, args.batch_date, batch_id, args.source_scn)
    commit_phase = False
    try:
        with oracledb.connect(user=user, password=password, dsn=dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(count_stmt, binds)
                expected_rows = int(cur.fetchone()[0])
            if expected_rows == 0 and not args.allow_empty_replace:
                raise RuntimeError("Source scope empty; refusing overwrite without --allow-empty-replace")
            LOG.info("SOURCE COUNT table=%s date=%s rows=%d", cfg.kind, args.batch_date, expected_rows)
            # One table transaction; conversion or row-count errors prevent commit.
            with table.transaction() as tx:
                for odf in conn.fetch_df_batches(
                    statement=stmt, parameters=binds, size=args.fetch_rows,
                    fetch_decimals=True, requested_schema=request_arrow,
                ):
                    if odf.num_rows() == 0:
                        continue
                    raw = pa.table(odf)
                    clean = make_arrow_table(raw, target_arrow, cfg, args.batch_date, ingested_at, batch_id)
                    rows += clean.num_rows
                    if rows > expected_rows:
                        raise RuntimeError(f"Source reconciliation exceeded: {rows}>{expected_rows}")
                    buffered_rows += clean.num_rows
                    buffered_bytes += clean.nbytes
                    chunks.append(clean)
                    if buffered_rows >= args.flush_rows or buffered_bytes >= args.flush_mib * 1024**2:
                        flush(tx)
                flush(tx)
                if rows != expected_rows:
                    raise RuntimeError(f"Source row reconciliation failed: read={rows}, source={expected_rows}")
                if rows == 0:
                    tx.delete(filt, snapshot_properties=props)
                LOG.info("RECONCILED table=%s rows=%d; proceeding to catalog commit", cfg.kind, rows)
                commit_phase = True
        table.refresh()
        snapshot = table.current_snapshot()
        LOG.info("SUCCESS table=%s date=%s rows=%d snapshot=%s batch_id=%s",
                 cfg.kind, args.batch_date, rows, snapshot.snapshot_id if snapshot else None, batch_id)
    except Exception:
        if commit_phase:
            LOG.exception("FAILED AFTER COMMIT PHASE STARTED / OUTCOME MAY BE UNKNOWN. "
                          "Verify Iceberg snapshot before retry. table=%s batch_id=%s",
                          cfg.kind, batch_id)
        else:
            LOG.exception("FAILED BEFORE ICEBERG COMMIT. table=%s batch_id=%s",
                          cfg.kind, batch_id)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True, choices=["orders", "lineitem"])
    parser.add_argument("--batch-date", required=True, type=parse_date)
    parser.add_argument("--source-scn", type=int, default=None,
                        help="Optional source SCN; pass the SAME SCN to both tables for source consistency")
    parser.add_argument("--batch-id", default=None,
                        help="Optional externally supplied logical batch id (Airflow run identifier)")
    parser.add_argument("--fetch-rows", type=int, default=25_000)
    parser.add_argument("--flush-rows", type=int, default=200_000)
    parser.add_argument("--flush-mib", type=int, default=128)
    parser.add_argument("--allow-empty-replace", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run(args)


if __name__ == "__main__":
    main()