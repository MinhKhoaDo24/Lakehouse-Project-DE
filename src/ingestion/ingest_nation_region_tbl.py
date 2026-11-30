import argparse
import logging
import os

from oracledb import connect
import pyarrow as pa

from pyiceberg.catalog import load_catalog, Catalog
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import DataScan
from pyiceberg.types import DecimalType, NestedField, StringType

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

def ensure_table(        
    catalog: Catalog, 
    name: str, 
    schema: Schema):

    table = catalog.create_table_if_not_exists(
        identifier=f"bronze.{name}",
        schema=schema,
        partition_spec=PartitionSpec(),
        properties=TABLE_PROPERTIES,
    )

    if table.spec().fields:
        raise ValueError(
            f"bronze.{name}: expected unpartitioned table"
        )

    return table

# ==========================================
# ARGUMENTS
# ==========================================
parser = argparse.ArgumentParser()

parser.add_argument(
    "--table",
    choices=["nation", "region", "all"],
    default="all",
)

args = parser.parse_args()
# ==================================================
# CONFIGURATION
# ==================================================

ORACLE_USER = os.environ.get("ORACLE_USER")
ORACLE_PASSWORD = os.environ.get("ORACLE_PASSWORD")
ORACLE_DSN = os.environ.get("ORACLE_DSN")
ICEBERG_CATALOG = os.environ.get("ICEBERG_CATALOG")
ORACLE_NATION_TABLE = os.environ.get("ORACLE_NATION_TABLE")
ORACLE_REGION_TABLE = os.environ.get("ORACLE_REGION_TABLE")


LOG = logging.getLogger("oracle_bronze")

NATION_SCHEMA = Schema(
    NestedField(1, "n_nationkey", DecimalType(38, 0), required=True),
    NestedField(2, "n_name", StringType(), required=True),
    NestedField(3, "n_regionkey", DecimalType(38, 0), required=True),
    NestedField(4, "n_comment", StringType(), required=False),
)

REGION_SCHEMA = Schema(
    NestedField(1, "r_regionkey", DecimalType(38, 0), required=True),
    NestedField(2, "r_name", StringType(), required=True),
    NestedField(3, "r_comment", StringType(), required=False),
)

NATION_SQL = f"""
SELECT
    N_NATIONKEY,
    N_NAME,
    N_REGIONKEY,
    N_COMMENT
FROM {ORACLE_NATION_TABLE}
"""

REGION_SQL = f"""
SELECT
    R_REGIONKEY,
    R_NAME,
    R_COMMENT
FROM {ORACLE_REGION_TABLE}
"""

# ==================================================
# PROCESS
# ==================================================

def ingest_table(
    conn, 
    table, 
    name, 
    schema, 
    sql):

    target = schema.as_arrow()
    request_schema = pa.schema([
        pa.field(
            field.name.upper(),
            field.type,
            nullable=field.nullable,
        )
        for field in target
    ])

    with conn.cursor() as cursor:
        cursor.execute(
            f"SELECT COUNT(*) FROM ({sql}) src"
        )
        expected_rows = int(cursor.fetchone()[0])

    LOG.info(
        "SOURCE COUNT %s: rows=%d",
        name,
        expected_rows,
    )

    if expected_rows == 0:
        raise ValueError(
            f"{name}: empty source; refusing overwrite"
        )

    raw = pa.table(
        conn.fetch_df_all(
            statement=sql,
            fetch_decimals=True,
            requested_schema=request_schema,
        )
    )
    batch = raw.rename_columns([
        c.lower() for c in raw.column_names
    ])

    batch = batch.cast(target, safe=True)

    if batch.num_rows != expected_rows:
        raise ValueError(
            f"{name}: source={expected_rows}, "
            f"extracted={batch.num_rows}"
        )

    with table.transaction() as tx:

        tx.overwrite(
            batch,
            overwrite_filter=AlwaysTrue(),
        )

        # Count staged target before commit.

        staged_rows = DataScan(
            table_metadata=tx.table_metadata,
            io=table.io,
        ).count()

        if staged_rows != expected_rows:
            raise ValueError(
                f"{name}: source={expected_rows}, "
                f"staged={staged_rows}"
            )

        LOG.info(
            "RECONCILED %s: source=%d extracted=%d staged=%d",
            name,
            expected_rows,
            batch.num_rows,
            staged_rows,
        )

    LOG.info(
        "COMMITTED %s: rows=%d",
        name,
        batch.num_rows
    )


catalog = load_catalog(ICEBERG_CATALOG)
catalog.create_namespace_if_not_exists("bronze")

with connect(
    user=ORACLE_USER,
    password=ORACLE_PASSWORD,
    dsn=ORACLE_DSN,
) as conn:

    LOG.info("START table=%s", args.table)

    for name, schema, sql in (
        ("nation", NATION_SCHEMA, NATION_SQL),
        ("region", REGION_SCHEMA, REGION_SQL),
    ):

        if args.table not in ("all", name):
            continue

        table = ensure_table(
            catalog,
            name,
            schema,
        )

        ingest_table(
            conn=conn,
            table=table,
            name=name,
            schema=schema,
            sql=sql,
        )