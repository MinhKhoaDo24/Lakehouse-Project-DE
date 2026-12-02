
import os
import io
from datetime import date
import pyarrow as pa
import pyarrow.csv as csv
import argparse
from minio import Minio
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DoubleType,
    StringType,
    NestedField,
    DateType, LongType
)
from pyiceberg.partitioning import (
    PartitionSpec, 
    PartitionField
)
from pyiceberg.transforms import (
    IdentityTransform
)

parser = argparse.ArgumentParser()

parser.add_argument(
    "--ingest_date",
    type=str,
    required=True
)
args = parser.parse_args()

AIRFLOW_ACCESS_KEY = os.environ.get("AIRFLOW_ACCESS_KEY")
AIRFLOW_SECRET_KEY = os.environ.get("AIRFLOW_SECRET_KEY")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT")
ICEBERG_CATALOG = os.environ.get("ICEBERG_CATALOG")

bronze_part_table_schema = Schema(
    NestedField(1, "p_partkey", LongType(), False),
    NestedField(2, "p_name", StringType(), False),
    NestedField(3, "p_mfgr", StringType(), False),
    NestedField(4, "p_brand", StringType(), False),
    NestedField(5, "p_type", StringType(), False),
    NestedField(6, "p_size", LongType(), False),
    NestedField(7, "p_container", StringType(), False),
    NestedField(8, "p_retailprice", DoubleType(), False),
    NestedField(9, "p_comment", StringType(), False),
    NestedField(10, "ingest_date", DateType(), True)
)

part_partition_spec = PartitionSpec(
    PartitionField(
        source_id=10,
        field_id=1000,
        transform=IdentityTransform(),
        name="ingest_date"
    )
)

client = Minio(
    endpoint=MINIO_ENDPOINT,
    access_key=AIRFLOW_ACCESS_KEY,
    secret_key=AIRFLOW_SECRET_KEY,
    secure=False
)

catalog = load_catalog(ICEBERG_CATALOG)

catalog.create_namespace_if_not_exists(
    namespace="bronze"
)

catalog.create_table_if_not_exists(
    identifier="bronze.part",
    schema=bronze_part_table_schema,
    partition_spec=part_partition_spec
)

part_table = catalog.load_table("bronze.part")
target_schema = part_table.schema().as_arrow()

part_table_objects = client.list_objects(
    bucket_name="landing",
    prefix="part/",
    recursive=True
)

for obj in part_table_objects:
    if not obj.object_name.lower().endswith(".csv"):
        continue

    print(f"Reading: {obj.object_name}")

    response = client.get_object(
        bucket_name="landing",
        object_name=obj.object_name
    )

    try:
        content = response.read()
        content = content.replace(b"|\n", b"\n")
        content = content.replace(b"|\r\n", b"\r\n")
    finally:
        response.close()
        response.release_conn()

    try:
        arrow_table = csv.read_csv(
            io.BytesIO(content),
            parse_options=csv.ParseOptions(
                delimiter="|"
            ),
            read_options=csv.ReadOptions(
                column_names=[
                    "p_partkey",
                    "p_name",
                    "p_mfgr",
                    "p_brand",
                    "p_type",
                    "p_size",
                    "p_container",
                    "p_retailprice",
                    "p_comment"
                ]
            )
        )

        ingest_date = date.fromisoformat(args.ingest_date)
        arrow_table = arrow_table.append_column(
            "ingest_date",
            pa.repeat(
                pa.scalar(ingest_date, type=pa.date32()),
                arrow_table.num_rows
            )
        )

        arrow_table = arrow_table.cast(
            target_schema
        )

        part_table.dynamic_partition_overwrite(
            arrow_table
        )

        print(
            f"Written {arrow_table.num_rows} rows "
            f"from {obj.object_name}"
        )

    except Exception as e:
        print(f"Failed to ingest {obj.object_name}: {e}")
        raise