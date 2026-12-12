import argparse
import logging
import os
from datetime import date, datetime, time
from typing import List, Tuple
import json
import json
import io

from minio import Minio
from minio.error import S3Error

from oracledb import connect
import pyarrow as pa
from oracledb.connection import Connection

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import DataScan, Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    DateType,
    DoubleType,
    NestedField,
    PrimitiveType,
    StringType,
    LongType
    
)
logging.basicConfig(
    level=logging.INFO, 
    format="%(asctime)s %(levelname)s %(message)s")

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": "268435456",
}

# ==========================================
# FUNCTIONS
# ==========================================

def make_schema(
        columns: List[Tuple[str, PrimitiveType]]
    ):
    fields = columns + [("ingest_date", DateType())]
    return Schema(*[
        NestedField(i, name, dtype, required=True)
        for i, (name, dtype) in enumerate(fields, start=1)
    ])

def ensure_table(
        catalog: Catalog, 
        name: str, 
        schema: Schema
    ) -> Table:
    spec = PartitionSpec(
        PartitionField(
            source_id=schema.find_field("ingest_date").field_id,
            field_id=1000,
            transform=DayTransform(),
            name="ingest_date_day",
        )
    )

    table = catalog.create_table_if_not_exists(
        identifier=f"bronze.{name}",
        schema=schema,
        partition_spec=spec,
        properties=TABLE_PROPERTIES,
    )
    return table

# ==========================================
# ARGUMENTS
# ==========================================

parser = argparse.ArgumentParser()
parser.add_argument("--ingest_date", 
                    type=date.fromisoformat)
parser.add_argument("--table", 
                    type=str,
                    choices=["customer", "partsupp", "all"], 
                    default="all")
parser.add_argument("--allow-empty-replace",
                    action="store_true")
args = parser.parse_args()

# ==================================================
# CONFIGURATION
# ==================================================
AIRFLOW_ACCESS_KEY = os.environ.get("AIRFLOW_ACCESS_KEY")
AIRFLOW_SECRET_KEY = os.environ.get("AIRFLOW_SECRET_KEY")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT")
ICEBERG_CATALOG = os.environ.get("ICEBERG_CATALOG")

SCN_BUCKET = "landing"
SCN_PREFIX = "_metadata/oracle_scn"

client = Minio(
    endpoint=MINIO_ENDPOINT,
    access_key=AIRFLOW_ACCESS_KEY,
    secret_key=AIRFLOW_SECRET_KEY,
    secure=False
)

ORACLE_USER = os.environ.get("ORACLE_USER")
ORACLE_PASSWORD = os.environ.get("ORACLE_PASSWORD")
ORACLE_DSN = os.environ.get("ORACLE_DSN")
ORACLE_CUSTOMER_TABLE = os.environ.get("ORACLE_CUSTOMER_TABLE")
ORACLE_PARTSUPP_TABLE = os.environ.get("ORACLE_PARTSUPP_TABLE")
ICEBERG_CATALOG = os.environ.get("ICEBERG_CATALOG")

FETCH_ROWS = 25_000
FLUSH_ROWS = 75_000
FLUSH_BYTES = 128 * 1024**2
LOG = logging.getLogger("oracle_bronze")

CUSTOMER_SOURCE = [
    ("c_custkey", LongType()),
    ("c_name", StringType()),
    ("c_address", StringType()),
    ("c_nationkey", LongType()),
    ("c_phone", StringType()),
    ("c_acctbal", DoubleType()),
    ("c_mktsegment", StringType())
]

PARTSUPP_SOURCE = [
    ("ps_partkey", LongType()),
    ("ps_suppkey", LongType()),
    ("ps_availqty", LongType()),
    ("ps_supplycost", DoubleType())
]

CUSTOMER_SCHEMA = make_schema(CUSTOMER_SOURCE)
PARTSUPP_SCHEMA = make_schema(PARTSUPP_SOURCE)

CUSTOMER_SQL = (
    "SELECT " + ", ".join(name.upper() for name, _ in CUSTOMER_SOURCE)
    + f" FROM {ORACLE_CUSTOMER_TABLE}"
    + " AS OF SCN :snapshot_scn"
)
PARTSUPP_SQL = (
    "SELECT " + ", ".join(name.upper() for name, _ in PARTSUPP_SOURCE)
    + f" FROM {ORACLE_PARTSUPP_TABLE}"
    + " AS OF SCN :snapshot_scn"
)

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
    ingest_date: date,
    snapshot_scn: int,
    allow_empty: bool = False,
) -> None:
    target = schema.as_arrow()
    request_schema = pa.schema([
        pa.field(col.upper(), target.field(col).type)
        for col, _ in columns
    ])
    scope = EqualTo("ingest_date", ingest_date)

    chunks = []
    rows = buffered_rows = buffered_bytes = 0
    first = True

    with table.transaction() as tx:
        def flush():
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
            parameters={
                        "snapshot_scn": snapshot_scn
                    },
            size=FETCH_ROWS,
            fetch_decimals=True,
            requested_schema=request_schema,
        ):
            raw = pa.table(odf)
            n = raw.num_rows
            if n == 0:
                continue

            batch = raw.rename_columns([c.lower() for c in raw.column_names])
            batch = batch.append_column(
                "ingest_date",
                pa.repeat(pa.scalar(ingest_date, type=pa.date32()), n)
            )
            batch = batch.cast(target, safe=True)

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

        LOG.info("INGESTED %s: ingest_date=%s snapshot_scn=%d rows=%d", name, ingest_date, snapshot_scn, rows)
        
    LOG.info(
        "COMMITTED %s: ingest_date=%s snapshot_scn=%d rows=%d",
        name, ingest_date, snapshot_scn, rows
    )


catalog = load_catalog(ICEBERG_CATALOG)
catalog.create_namespace_if_not_exists("bronze")

with connect(
    user=ORACLE_USER, 
    password=ORACLE_PASSWORD,
    dsn=ORACLE_DSN) as conn:
    snapshot_scn = resolve_snapshot_scn(
    conn=conn,
    logical_date=args.ingest_date,
)

    LOG.info(
        "START | ingest_date=%s | snapshot_scn=%d",
        args.ingest_date,
        snapshot_scn
    )


    for name, schema, columns, sql in (
        ("customer", CUSTOMER_SCHEMA, CUSTOMER_SOURCE, CUSTOMER_SQL),
        ("partsupp", PARTSUPP_SCHEMA, PARTSUPP_SOURCE, PARTSUPP_SQL),
    ):
        if args.table not in ("all", name):
            continue
        table = ensure_table(
            catalog, 
            name, 
            schema
        )
        ingest_table(conn, table, name, schema, columns, sql,
                        args.ingest_date, snapshot_scn, args.allow_empty_replace)
