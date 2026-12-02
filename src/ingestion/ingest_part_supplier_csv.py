from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, localcontext
from typing import Iterator
from pyiceberg.expressions import EqualTo


import pyarrow as pa
from pyarrow import fs
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo, GreaterThan
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    DecimalType,
    IntegerType,
    NestedField,
    StringType,
)


MINIO_HOST_PORT = "minio1:9000"
MINIO_ACCESS_KEY = "6aecJ8OGLo7Vg7aHytxS"
MINIO_SECRET_KEY = "HSh7o3y46zKPs9sg9ufqUrOuirBAT2Fks7DTgryO"
MINIO_BUCKET = "lakehouse"
PART_CSV_KEY = "part.csv"
SUPPLIER_CSV_KEY = "supplier.csv"
ICEBERG_CATALOG = "polaris"
# -------------------------------------------------------------

LOG = logging.getLogger("csv_full_snapshot")
D38 = DecimalType(38, 0)
D15 = DecimalType(15, 2)
STR = StringType()
INT = IntegerType()

# TPC-H column order. Names are lowercase in Iceberg, source CSV may have uppercase headers.
# The TPC-H specification lists types, not whether your CSV uses header/delimiter.
PART_SOURCE = (
    ("p_partkey", D38, True),
    ("p_name", STR, True),
    ("p_mfgr", STR, True),
    ("p_brand", STR, True),
    ("p_type", STR, True),
    ("p_size", D38, True),
    ("p_container", STR, True),
    ("p_retailprice", D15, True),
    ("p_comment", STR, False),
)
SUPPLIER_SOURCE = (
    ("s_suppkey", D38, True),
    ("s_name", STR, True),
    ("s_address", STR, True),
    ("s_nationkey", D38, True),
    ("s_phone", STR, True),
    ("s_acctbal", D15, True),
    ("s_comment", STR, False),
)


@dataclass(frozen=True)
class Source:
    name: str
    csv_key: str
    columns: tuple
    key: tuple[str, ...]
    iceberg_table: str


def config(name: str) -> Source:
    if name == "part":
        return Source("part", PART_CSV_KEY, PART_SOURCE, ("p_partkey",), "bronze.part")
    if name == "supplier":
        return Source("supplier", SUPPLIER_CSV_KEY, SUPPLIER_SOURCE, ("s_suppkey",), "bronze.supplier")
    raise ValueError(name)


def make_fs() -> fs.S3FileSystem:
    if not MINIO_ACCESS_KEY or not MINIO_SECRET_KEY:
        raise ValueError("Set MINIO_ACCESS_KEY and MINIO_SECRET_KEY environment variables")
    return fs.S3FileSystem(
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        endpoint_override=MINIO_HOST_PORT,
        scheme="http",
        region="us-east-1",
    )


def iceberg_schema(cfg: Source) -> Schema:
    fields = [NestedField(i, n, typ, required=required)
              for i, (n, typ, required) in enumerate(cfg.columns, 1)]
    n = len(fields)
    fields.append(NestedField(n + 1, "ingest_date", DateType(), required=True))
    return Schema(*fields)


def ensure_table(catalog, cfg: Source):
    catalog.create_namespace_if_not_exists("bronze")
    schema = iceberg_schema(cfg)
    spec = PartitionSpec(PartitionField(
        source_id=schema.find_field("ingest_date").field_id,
        field_id=1000,
        transform=IdentityTransform(),
        name="ingest_date",
    ))
    catalog.create_table_if_not_exists(
        identifier=cfg.iceberg_table,
        schema=schema,
        partition_spec=spec,
        properties={
            "format-version": "2",
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "zstd",
        },
    )
    table = catalog.load_table(cfg.iceberg_table)
    actual = {f.name: f for f in table.schema().fields}
    if set(actual) != {f.name for f in schema.fields}:
        raise RuntimeError(
            f"Iceberg table has incompatible columns: {cfg.iceberg_table}. "
            "Migrate or rebuild the old delta table before using full snapshots."
        )
    for expected in schema.fields:
        got = actual[expected.name]
        if (got.field_type, got.required) != (expected.field_type, expected.required):
            raise RuntimeError(f"Iceberg schema mismatch {expected.name}: {got} vs {expected}")
    actual_spec = table.spec().fields
    if (len(actual_spec) != 1
            or actual_spec[0].source_id != table.schema().find_field("ingest_date").field_id
            or not isinstance(actual_spec[0].transform, IdentityTransform)):
        raise RuntimeError("Snapshot table must be identity partitioned on ingest_date")
    return table


def _parse_decimal(text: str, precision: int, scale: int, name: str) -> Decimal:
    try:
        d = Decimal(text.strip())
    except InvalidOperation as ex:
        raise ValueError(f"{name}: invalid decimal {text!r}") from ex
    if not d.is_finite():
        raise ValueError(f"{name}: non-finite decimal {text!r}")
    # Decimal(38,0) needs more than Python's default 28-digit context.
    with localcontext() as ctx:
        ctx.prec = max(50, precision + 5)
        unit = Decimal(1).scaleb(-scale)
        quantized = d.quantize(unit)
        if d != quantized:
            raise ValueError(f"{name}: too many decimal places: {text!r}")
        if abs(quantized) >= Decimal(10) ** (precision - scale):
            raise ValueError(f"{name}: exceeds decimal({precision},{scale}): {text!r}")
        return quantized


def convert_row(values: list[str], cfg: Source, line_no: int) -> dict:
    result = {}
    for (name, typ, required), value in zip(cfg.columns, values):
        if value == "" and not required:
            result[name] = None
        elif isinstance(typ, DecimalType):
            result[name] = _parse_decimal(value, typ.precision, typ.scale, name)
        elif isinstance(typ, IntegerType):
            if not re.fullmatch(r"[+-]?\d+", value.strip()):
                raise ValueError(f"{name}: invalid integer: {value!r}")
            number = int(value)
            if not -(2 ** 31) <= number < 2 ** 31:
                raise ValueError(f"{name}: int32 overflow: {number}")
            result[name] = number
        else:
            if required and value == "":
                raise ValueError(f"{name}: required string is empty")
            result[name] = value
    return result


def _delimiter(sample: str, choice: str) -> str:
    known = {"comma": ",", "pipe": "|", "tab": "\t", "semicolon": ";"}
    if choice != "auto":
        return known[choice]
    try:
        return csv.Sniffer().sniff(sample, delimiters=",|;\t").delimiter
    except csv.Error:
        first = next((s for s in sample.splitlines() if s.strip()), "")
        return max((",", "|", "\t", ";"), key=first.count)


def read_csv_rows(store: fs.S3FileSystem, cfg: Source, delimiter_choice: str) -> Iterator[dict]:
    path = f"{MINIO_BUCKET}/{cfg.csv_key.lstrip('/')}"
    info = store.get_file_info(path)
    if info.type != fs.FileType.File:
        raise FileNotFoundError(f"MinIO object not found: s3://{path}")
    # First read a small sample, then reopen as a sequential stream.
    with store.open_input_stream(path) as sample_stream:
        sample = sample_stream.read(65536).decode("utf-8-sig")
    delim = _delimiter(sample, delimiter_choice)
    expected = [n for n, _, _ in cfg.columns]
    with store.open_input_stream(path) as binary:
        with io.TextIOWrapper(binary, encoding="utf-8-sig", newline="") as text:
            reader = csv.reader(text, delimiter=delim)
            first = True
            for line_no, values in enumerate(reader, 1):
                if not values or (len(values) == 1 and not values[0].strip()):
                    continue
                # Standard TPC-H files may use a trailing '|' with an empty final field.
                if delim == "|" and len(values) == len(expected) + 1 and values[-1] == "":
                    values = values[:-1]
                if first:
                    first = False
                    if [v.strip().lower() for v in values] == expected:
                        LOG.info("HEADER detected in s3://%s", path)
                        continue
                    LOG.info("HEADER absent in s3://%s (using TPC-H column order)", path)
                if len(values) != len(expected):
                    raise ValueError(
                        f"s3://{path} line={line_no}: expected {len(expected)} fields "
                        f"({expected}), got {len(values)}; delimiter={delim!r}"
                    )
                try:
                    yield convert_row(values, cfg, line_no)
                except Exception as ex:
                    raise ValueError(f"s3://{path} line={line_no}: {ex}") from ex


def key_of(row: dict, cfg: Source) -> tuple:
    return tuple(row[name] for name in cfg.key)





def to_snapshot_row(row: dict, run_date: date) -> dict:
    return {**row, "ingest_date": run_date}


def ingest(cfg: Source, run_date: date, delimiter: str, flush_rows: int,
           batch_id: str | None, allow_empty_source: bool, inspect_only: bool) -> None:
    if flush_rows <= 0:
        raise ValueError("--flush-rows must be positive")
    store = make_fs()
    path = f"s3://{MINIO_BUCKET}/{cfg.csv_key}"
    if inspect_only:
        sample = []
        for row in read_csv_rows(store, cfg, delimiter):
            sample.append(row)
            if len(sample) == 3:
                break
        LOG.info("PREVIEW table=%s source=%s first_%d_rows=%s",
                 cfg.name, path, len(sample), sample)
        return

    catalog = load_catalog(ICEBERG_CATALOG)
    table = ensure_table(catalog, cfg)
    # Preserve the original guard: the source files may represent only the current day.
    
    batch_id = batch_id or str(uuid.uuid4())
    target = table.schema().as_arrow()
    partition_filter = EqualTo("ingest_date", run_date)
    # Batch ID is operational snapshot metadata, not a table column.
    props = {"pipeline.mode": "minio_csv_full_snapshot",
             "pipeline.batch_id": batch_id,
             "pipeline.run_date": run_date.isoformat(),
             "pipeline.source": path}
    buf: list[dict] = []
    source_seen: set[tuple] = set()
    source_count = 0
    first_chunk = True
    commit_phase = False

    def flush(tx):
        nonlocal first_chunk
        if not buf:
            return
        arrow = pa.Table.from_pylist(buf, schema=target)
        if first_chunk:
            tx.overwrite(arrow, overwrite_filter=partition_filter, snapshot_properties=props)
            first_chunk = False
        else:
            tx.append(arrow, snapshot_properties=props)
        LOG.info("STAGED table=%s rows=%s", cfg.name, arrow.num_rows)
        buf.clear()

    LOG.info("START table=%s date=%s source=%s batch_id=%s",
             cfg.name, run_date, path, batch_id)
    try:
        with table.transaction() as tx:
            for row in read_csv_rows(store, cfg, delimiter):
                key = key_of(row, cfg)
                if key in source_seen:
                    raise ValueError(f"Duplicate business key in CSV: {key}")
                source_seen.add(key)
                source_count += 1
                buf.append(to_snapshot_row(row, run_date))
                if len(buf) >= flush_rows:
                    flush(tx)
            if source_count == 0 and not allow_empty_source:
                raise RuntimeError("CSV is empty; refusing to replace the partition. Use --allow-empty-source explicitly")
            flush(tx)
            if first_chunk:
                # Explicitly allowed empty snapshot: clear only this day's partition.
                tx.delete(partition_filter, snapshot_properties=props)
            LOG.info("RECONCILED table=%s source=%d", cfg.name, source_count)
            commit_phase = True
        table.refresh()
        snapshot = table.current_snapshot()
        LOG.info("SUCCESS table=%s date=%s source=%d snapshot=%s",
                 cfg.name, run_date, source_count,
                 snapshot.snapshot_id if snapshot else None)
    except Exception:
        LOG.exception("%s table=%s date=%s batch_id=%s",
                      "COMMIT OUTCOME MAY BE UNKNOWN" if commit_phase else "INGESTION FAILED",
                      cfg.name, run_date, batch_id)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True, choices=("part", "supplier", "all"))
    parser.add_argument("--run-date", required=True, type=date.fromisoformat)
    parser.add_argument("--delimiter", choices=("auto", "comma", "pipe", "tab", "semicolon"), default="auto")
    parser.add_argument("--flush-rows", type=int, default=25000)
    parser.add_argument("--batch-id", default=None)
    parser.add_argument("--allow-empty-source", action="store_true")
    parser.add_argument("--inspect-only", action="store_true",
                        help="Read up to 3 CSV data rows and verify type conversion; no Iceberg writes")
    args = parser.parse_args()
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for name in (("part", "supplier") if args.table == "all" else (args.table,)):
        ingest(config(name), args.run_date, args.delimiter, args.flush_rows,
               args.batch_id, args.allow_empty_source, args.inspect_only)


if __name__ == "__main__":
    main()
