import argparse
import logging
import os
from typing import List, Tuple
from datetime import date, datetime, time, timedelta

from oracledb import connect, Connection
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import DataScan, Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    DateType, 
    DecimalType, 
    NestedField, 
    StringType,
    PrimitiveType, 
    DoubleType, LongType
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": "268435456",
}

# ==========================================
# FUNCTIONS
# ==========================================

def make_schema(columns):
    fields = columns + (
        ("order_date", DateType()),
    )
    return Schema(*[
        NestedField(i, name, dtype, required=True)
        for i, (name, dtype) in enumerate(fields, start=1)
    ])

def ensure_table(catalog, name, schema):
    spec = PartitionSpec(PartitionField(
        source_id=schema.find_field("order_date").field_id,
        field_id=1000,
        transform=DayTransform(),
        name="order_date_day",
    ))
    table = catalog.create_table_if_not_exists(
        identifier=f"bronze.{name}",
        schema=schema,
        partition_spec=spec,
        properties=TABLE_PROPERTIES,
    )
    
    fields = table.spec().fields
    if (len(fields) != 1 or not isinstance(fields[0].transform, DayTransform)
            or fields[0].source_id != table.schema().find_field("order_date").field_id):
        raise ValueError(f"bronze.{name}: expected day(order_date); migrate existing partition spec first")
    return table

# ==================================================
# CONFIGURATION
# ==================================================

ORACLE_USER = os.environ.get("ORACLE_USER")
ORACLE_PASSWORD = os.environ.get("ORACLE_PASSWORD")
ORACLE_DSN = os.environ.get("ORACLE_DSN")
ORACLE_ORDERS_TABLE = os.environ.get("ORACLE_ORDERS_TABLE")
ORACLE_LINEITEM_TABLE = os.environ.get("ORACLE_LINEITEM_TABLE")
ICEBERG_CATALOG = os.environ.get("ICEBERG_CATALOG")

FETCH_ROWS = 25_000
FLUSH_ROWS = 200_000
FLUSH_BYTES = 128 * 1024**2
LOG = logging.getLogger("oracle_bronze")

ORDERS_SOURCE = (
    ("o_orderkey", LongType()),
    ("o_custkey", LongType()),
    ("o_orderstatus", StringType()),
    ("o_totalprice", DoubleType()),
    ("o_orderdate", DateType()),
    ("o_orderpriority", StringType()),
    ("o_clerk", StringType()),
    ("o_shippriority", LongType()),
    #("o_comment", StringType()),
)
LINEITEM_SOURCE = (
    ("l_orderkey", LongType()),
    ("l_partkey", LongType()),
    ("l_suppkey", LongType()),
    ("l_linenumber", LongType()),
    ("l_quantity", DoubleType()),
    ("l_extendedprice", DoubleType()),
    ("l_discount", DoubleType()),
    ("l_tax", DoubleType()),
    ("l_returnflag", StringType()),
    ("l_linestatus", StringType()),
    ("l_shipdate", DateType()),
    ("l_commitdate", DateType()),
    ("l_receiptdate", DateType()),
    ("l_shipinstruct", StringType()),
    ("l_shipmode", StringType()),
    #("l_comment", StringType()),
)

ORDERS_SCHEMA = make_schema(ORDERS_SOURCE)
LINEITEM_SCHEMA = make_schema(LINEITEM_SOURCE)

WHERE = "WHERE o.O_ORDERDATE >= :start_dt AND o.O_ORDERDATE < :end_dt"
ORDERS_FROM = f"FROM {ORACLE_ORDERS_TABLE} o"
LINEITEM_FROM = (
    f"""
    FROM {ORACLE_LINEITEM_TABLE} l
    JOIN {ORACLE_ORDERS_TABLE} o
    ON l.L_ORDERKEY = o.O_ORDERKEY
    """
)
ORDERS_SQL = (
    "SELECT " + ", ".join(f"o.{name.upper()}" for name, _ in ORDERS_SOURCE)
    + f" {ORDERS_FROM} {WHERE}"
)
LINEITEM_SQL = (
    "SELECT " + ", ".join(f"l.{name.upper()}" for name, _ in LINEITEM_SOURCE)
    + f" {LINEITEM_FROM} {WHERE}"
)


# ==========================================
# ARGUMENTS
# ==========================================
parser = argparse.ArgumentParser()
parser.add_argument("--batch-date", 
                    required=True, 
                    type=date.fromisoformat)
parser.add_argument("--table", 
                    choices=["orders", "lineitem", "all"], 
                    default="all")
parser.add_argument("--allow-empty-replace", 
                    action="store_true")
args = parser.parse_args()

# ==================================================
# PROCESS
# ==================================================

def ingest_table(
    conn: Connection,
    table: Table,
    name: str,
    schema: Schema,
    columns: List[Tuple[str, PrimitiveType]],
    sql: str,
    binds: dict,
    batch_date: date,
    allow_empty: bool,
) -> None:
    target = schema.as_arrow()
    request_schema = pa.schema([
         pa.field(
        col.upper(),
        pa.timestamp("s") if isinstance(dtype, DateType) 
        else target.field(col).type
    )
    for col, dtype in columns
    ])
    scope = EqualTo("order_date", batch_date)

    chunks = []
    rows = buffered_rows = buffered_bytes = 0
    first = True
    with table.transaction() as tx:
        def flush() -> None:
            nonlocal first, buffered_rows, buffered_bytes
            if not chunks:
                return

            batch = pa.concat_tables(chunks)
            if first:
                tx.overwrite(batch, overwrite_filter=scope)
                first = False
            else:
                tx.append(batch)

            LOG.info("STAGED %s: %d rows", name, batch.num_rows)
            chunks.clear()
            buffered_rows = buffered_bytes = 0

        for odf in conn.fetch_df_batches(
            statement=sql,
            parameters=binds,
            size=FETCH_ROWS,
            fetch_decimals=True,
            requested_schema=request_schema,
        ):
            raw = pa.table(odf)
            n = raw.num_rows
            if n == 0:
                continue

            raw = raw.rename_columns([c.lower() for c in raw.column_names])

            arrays = []
            for field in target:
                if field.name == "order_date":
                    arrays.append(
                        pa.repeat(
                            pa.scalar(batch_date, type=pa.date32()),
                            n
                        )
                    )
                    continue

                column = raw[field.name].combine_chunks()
                column = column.cast(field.type, safe=True)
                if len(column) != n:
                    raise ValueError(
                        f"{name}: column={field.name}, "
                        f"expected={n}, actual={len(column)}"
                    )
                arrays.append(column)

            batch = pa.Table.from_arrays(arrays, schema=target)

            chunks.append(batch)
            rows += n
            buffered_rows += n
            buffered_bytes += batch.nbytes

            if buffered_rows >= FLUSH_ROWS or buffered_bytes >= FLUSH_BYTES:
                flush()

        flush()

        if rows == 0:
            tx.delete(delete_filter=scope)

        LOG.info("INGESTED %s: order_date=%s rows=%d", name, batch_date, rows)

    LOG.info("COMMITTED %s: rows=%d", name, rows)


catalog = load_catalog(ICEBERG_CATALOG)
catalog.create_namespace_if_not_exists("bronze")
start = datetime.combine(args.batch_date, time.min)

with connect(
    user=ORACLE_USER, 
    password=ORACLE_PASSWORD,
    dsn=ORACLE_DSN) as conn:

    binds = {"start_dt": start, "end_dt": start + timedelta(days=1)}
    LOG.info("START batch_date=%s", args.batch_date)

    for name, schema, columns, sql in (
        ("orders", ORDERS_SCHEMA, ORDERS_SOURCE, ORDERS_SQL),
        ("lineitem", LINEITEM_SCHEMA, LINEITEM_SOURCE, LINEITEM_SQL),
    ):
        if args.table not in ("all", name):
            continue
        table = ensure_table(catalog, name, schema)
        ingest_table(conn, table, name, schema, columns, sql, binds,
                        args.batch_date, args.allow_empty_replace)
