import argparse
import logging
import os
import json
import io

from typing import List, Tuple
from datetime import date, datetime, time, timedelta

from minio import Minio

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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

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

    if (len(fields) != 1
            or not isinstance(fields[0].transform, DayTransform)
            or fields[0].source_id != table.schema().find_field("order_date").field_id):

        raise ValueError(
            f"bronze.{name}: expected day(order_date); "
            "migrate existing partition spec first"
        )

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

# MinIO configuration

AIRFLOW_ACCESS_KEY = os.environ.get("AIRFLOW_ACCESS_KEY")
AIRFLOW_SECRET_KEY = os.environ.get("AIRFLOW_SECRET_KEY")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT")

SCN_BUCKET = "landing"
SCN_PREFIX = "_metadata/oracle_scn"

client = Minio(
    endpoint=MINIO_ENDPOINT,
    access_key=AIRFLOW_ACCESS_KEY,
    secret_key=AIRFLOW_SECRET_KEY,
    secure=False
)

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
)

ORDERS_SCHEMA = make_schema(ORDERS_SOURCE)
LINEITEM_SCHEMA = make_schema(LINEITEM_SOURCE)

WHERE = "WHERE o.O_ORDERDATE >= :start_dt AND o.O_ORDERDATE < :end_dt"

ORDERS_FROM = (
    f"FROM {ORACLE_ORDERS_TABLE} AS OF SCN :snapshot_scn o"
)

LINEITEM_FROM = (
    f"""
    FROM {ORACLE_LINEITEM_TABLE} AS OF SCN :snapshot_scn l
    JOIN {ORACLE_ORDERS_TABLE} AS OF SCN :snapshot_scn o
    ON l.L_ORDERKEY = o.O_ORDERKEY
    """
)

ORDERS_SQL = (
    "SELECT " + ", ".join(
        f"o.{name.upper()}"
        for name, _ in ORDERS_SOURCE
    )
    + f" {ORDERS_FROM} {WHERE}"
)

LINEITEM_SQL = (
    "SELECT " + ", ".join(
        f"l.{name.upper()}"
        for name, _ in LINEITEM_SOURCE
    )
    + f" {LINEITEM_FROM} {WHERE}"
)


# ==========================================
# ARGUMENTS
# ==========================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--batch_date",
    required=True,
    type=date.fromisoformat
)

parser.add_argument(
    "--table",
    choices=["orders", "lineitem", "all"],
    default="all"
)

parser.add_argument(
    "--allow-empty-replace",
    action="store_true"
)

args = parser.parse_args()


# ==================================================
# SCN MANAGEMENT
# ==================================================

def get_current_scn(conn: Connection) -> int:

    with conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER
            FROM DUAL
            """
        )

        return int(cursor.fetchone()[0])


def load_saved_scn(
    logical_date: date
) -> int | None:

    object_name = (
        f"{SCN_PREFIX}/{logical_date.isoformat()}.json"
    )

    objects = client.list_objects(
        bucket_name=SCN_BUCKET,
        prefix=object_name,
        recursive=True
    )

    exists = any(
        obj.object_name == object_name
        for obj in objects
    )

    if not exists:

        LOG.info(
            "SCN metadata not found | object=%s",
            object_name
        )

        return None

    response = client.get_object(
        bucket_name=SCN_BUCKET,
        object_name=object_name
    )

    try:
        metadata = json.loads(response.read())

    finally:
        response.close()
        response.release_conn()

    if metadata["logical_date"] != logical_date.isoformat():
        raise ValueError("SCN metadata date mismatch")

    snapshot_scn = int(metadata["snapshot_scn"])

    if snapshot_scn <= 0:
        raise ValueError("Invalid saved SCN")

    return snapshot_scn


def save_scn(
    logical_date: date,
    snapshot_scn: int
) -> None:

    object_name = (
        f"{SCN_PREFIX}/{logical_date.isoformat()}.json"
    )

    metadata = {
        "logical_date": logical_date.isoformat(),
        "snapshot_scn": snapshot_scn
    }

    content = json.dumps(
        metadata,
        indent=4
    ).encode("utf-8")

    client.put_object(
        bucket_name=SCN_BUCKET,
        object_name=object_name,
        data=io.BytesIO(content),
        length=len(content),
        content_type="application/json"
    )

    LOG.info(
        "SAVED SCN | object=%s | scn=%d",
        object_name,
        snapshot_scn
    )


def resolve_snapshot_scn(
    conn: Connection,
    logical_date: date
) -> int:

    saved_scn = load_saved_scn(logical_date)

    if saved_scn is not None:

        LOG.info(
            "REUSE SCN | logical_date=%s | scn=%d",
            logical_date,
            saved_scn
        )

        return saved_scn

    snapshot_scn = get_current_scn(conn)

    save_scn(
        logical_date=logical_date,
        snapshot_scn=snapshot_scn
    )

    LOG.info(
        "NEW SCN | logical_date=%s | scn=%d",
        logical_date,
        snapshot_scn
    )

    return snapshot_scn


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
                
        if rows == 0 and not allow_empty:
            raise ValueError(
                f"{name}: empty source; use --allow-empty-replace if intended"
            )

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
    dsn=ORACLE_DSN
) as conn:

    snapshot_scn = resolve_snapshot_scn(
    conn=conn,
    logical_date=args.batch_date,
)

    binds = {
        "start_dt": start,
        "end_dt": start + timedelta(days=1),
        "snapshot_scn": snapshot_scn
    }

    LOG.info(
        "START | batch_date=%s | snapshot_scn=%d",
        args.batch_date,
        snapshot_scn
    )

    for name, schema, columns, sql in (
        ("orders", ORDERS_SCHEMA, ORDERS_SOURCE, ORDERS_SQL),
        ("lineitem", LINEITEM_SCHEMA, LINEITEM_SOURCE, LINEITEM_SQL),
    ):
        if args.table not in ("all", name):
            continue

        table = ensure_table(catalog, name, schema)

        ingest_table(
            conn, table, name, schema, columns, sql, binds,
            args.batch_date, args.allow_empty_replace
        )