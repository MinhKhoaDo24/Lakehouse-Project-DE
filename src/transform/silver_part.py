import argparse
from datetime import date

from pyspark.sql import SparkSession, DataFrame, functions as F
import great_expectations as gx
import great_expectations.expectations as gxe


CATALOG = "lakehouse"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"


def run_gx(
        df: DataFrame,
        expectations: list,
        step: str) -> None:
    """
    Run a group of Great Expectations on a Spark DataFrame and fail the task if any of them fails.

    Args:
        df: Spark DataFrame to validate.
        expectations: List of Great Expectations expectations (gxe.Expect...).
        step: Name of the check, used in log and error messages.

    Returns:
        None. Raises ValueError if at least one expectation fails.
    """
    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": df})

    suite = gx.ExpectationSuite(
        name=step,
        expectations=expectations)

    result = batch.validate(suite)

    failed = [r for r in result.results
              if not r.success]

    for r in failed:
        print("FAILED:", r.expectation_config.type, r.expectation_config.kwargs)
        print("       ", r.result)
    if failed:
        raise ValueError(
            f"[{step}] {len(failed)} expectation(s) failed")
    print(f"[{step}] OK ({len(expectations)} expectations)")


def check_schema(
        df: DataFrame,
        expected: dict,
        step: str) -> None:
    """
    Validate that a DataFrame matches the data contract: same columns (no missing, no extra) and same data types.

    Args:
        df: Spark DataFrame to validate.
        expected: Contract as {column_name: spark_type}, e.g. {"o_orderkey": "decimal(38,0)"}.
        step: Name of the check, used in log and error messages.

    Returns:
        None. Raises ValueError if columns or data types do not match.
    """
    # 1. Cột thiếu / thừa dùng Great Expectations
    run_gx(
        df,
        [gxe.ExpectTableColumnsToMatchSet(
            column_set=list(expected),
            exact_match=True)],
        f"{step} - columns",
    )

    # 2. Data type -> so sánh trực tiếp với schema Spark (GX không kiểm tra được precision của decimal)
    actual = {
        f.name: f.dataType.simpleString()
        for f in df.schema.fields}

    wrong = {c: {
        "expected": t,
        "actual": actual[c]}
        for c, t in expected.items()
        if actual[c] != t}
    if wrong:
        raise ValueError(f"[{step}] wrong data types: {wrong}")
    print(f"[{step}] data types OK")


def normalize(
        df: DataFrame,
        rtrim_cols: list = (),
        trim_cols: list = ()) -> DataFrame:
    """
    Remove the blank-padding of Oracle CHAR columns without changing the meaning of the data.

    Args:
        df: Input Spark DataFrame.
        rtrim_cols: Columns to apply rtrim() (trailing spaces only).
        trim_cols: Columns to apply trim() (leading and trailing spaces).

    Returns:
        New DataFrame with the normalized columns.
    """
    for c in rtrim_cols:
        df = df.withColumn(c, F.rtrim(F.col(c)))

    for c in trim_cols:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df


def check_fk(
        child: DataFrame,
        child_cols: list,
        parent: DataFrame,
        parent_cols: list,
        step: str) -> None:
    """
    Check referential integrity with a left_anti join: every child key must exist in the parent.

    Args:
        child: Child DataFrame (the one holding the foreign key).
        child_cols: Foreign key columns in the child.
        parent: Parent DataFrame, already filtered to the correct batch / snapshot.
        parent_cols: Key columns in the parent, same order as child_cols.
        step: Name of the check, used in log and error messages.

    Returns:
        None. Raises ValueError if at least one child row has no matching parent.
    """
    parent_keys = parent.select(*parent_cols)
    #join bảng
    cond = [
        child[c] == parent_keys[p]
        for c, p in zip(child_cols, parent_cols)]

    orphans = child.join(
        parent_keys,
        on=cond,
        how="left_anti")

    n_orphans = orphans.count()
    if n_orphans > 0:
        orphans.select(*child_cols).distinct().show(
            10, truncate=False)

        raise ValueError(
            f"[{step}] {n_orphans} orphan row(s)")
    print(f"[{step}] OK - no orphan")


def create_silver_table(
        table: str,
        schema: dict,
        partition_col: str = None) -> None:
    """
    Create the Silver Iceberg table (if it does not exist) from the contract. All columns are NOT NULL.

    Args:
        table: Full table name, e.g. "lakehouse.silver.orders".
        schema: Contract as {column_name: spark_type}.
        partition_col: Date column used for the hidden partition days(col). None = no partition.

    Returns:
        None.
    """
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER}")
    cols = ",\n  ".join(
        f"{c} {t} NOT NULL"
        for c, t in schema.items())
    part = f"PARTITIONED BY (days({partition_col}))" if partition_col else ""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols}\n) USING iceberg {part}")


def overwrite_partition(
        df: DataFrame,
        table: str,
        partition_col: str,
        batch_date) -> None:
    """
    Replace exactly one day of the table with df (overwrite by explicit filter, works even if df is empty).

    Args:
        df: DataFrame to write.
        table: Full table name.
        partition_col: Date column of the partition, e.g. "order_date" or "ingest_date".
        batch_date: The day (datetime.date) to replace. Other days are untouched.

    Returns:
        None.
    """
    # check-nullability=false: cột trong df là nullable nhưng đã được GX kiểm tra NOT NULL ở trên
    (df.writeTo(table)
       .option("check-nullability", "false")
       .overwrite(F.col(partition_col) == F.lit(batch_date)))


BRONZE_PART_SCHEMA = {
    "p_partkey": "bigint",
    "p_name": "string",
    "p_mfgr": "string",
    "p_brand": "string",
    "p_type": "string",
    "p_size": "bigint",
    "p_container": "string",
    "p_retailprice": "double",
    "p_comment": "string",
    "ingest_date": "date",
}


SILVER_PART_SCHEMA = {
    "p_partkey": "bigint",
    "p_name": "string",
    "p_mfgr": "string",
    "p_brand": "string",
    "p_type": "string",
    "p_size": "bigint",
    "p_container": "string",
    "p_retailprice": "double",
    "ingest_date": "date",
}




def transform_part(
        batch_date,
        allow_empty):
    """
    Transform PART from Bronze to Silver (uses the global spark created in __main__).
    PART: single partition ingest_date, partition overwrite.

    Args:
        batch_date: Batch day (datetime.date), used as order_date / ingest_date.
        allow_empty: If False, fail when Bronze has 0 rows. If True, allow an empty overwrite.

    Returns:
        None. Raises an exception (and writes nothing) if any check fails.
    """
    # 1. Read Bronze
    # Bronze: chỉ đọc đúng partition ingest_date của batch
    bronze_part = spark.table(f"{BRONZE}.part").filter(F.col("ingest_date") == F.lit(batch_date))
    n_bronze_part = bronze_part.count()
    print("bronze rows:", n_bronze_part)

    if n_bronze_part == 0 and not allow_empty:
        raise ValueError(f"Bronze part rỗng cho batch {batch_date}. Chỉ cho phép khi --allow-empty-overwrite")

    # 2. Input schema validation
    check_schema(bronze_part, BRONZE_PART_SCHEMA, "part - input")

    # 3. Transform
    silver_part = (
        bronze_part
        .select(*SILVER_PART_SCHEMA)   # bỏ p_comment
    )
    silver_part = normalize(silver_part, rtrim_cols=[], trim_cols=["p_mfgr", "p_brand", "p_type", "p_container"])

    # 4. Output schema validation + reconciliation
    check_schema(silver_part, SILVER_PART_SCHEMA, "part - output")

    # Reconciliation: bronze scoped count = transformed count
    run_gx(silver_part, [gxe.ExpectTableRowCountToEqual(value=n_bronze_part)], "part - reconciliation")

    # 5. NULL / empty string
    # Tất cả cột đều NOT NULL -> không fill, không drop, có NULL là fail
    EMPTY_COLS = ["p_name", "p_mfgr", "p_brand", "p_type", "p_container"]   # name / status / phone / categorical
    expectations = [
        gxe.ExpectColumnValuesToNotBeNull(column=c)
        for c in silver_part.columns
    ]
    expectations += [
        gxe.ExpectColumnValuesToNotMatchRegex(column=c, regex=r"^\s*$")
        for c in EMPTY_COLS
    ]
    run_gx(silver_part, expectations, "part - null & empty")

    # 6. Duplicate natural key
    # Natural key không được trùng (không dùng dropDuplicates)
    run_gx(silver_part, [gxe.ExpectColumnValuesToBeUnique(column="p_partkey")], "part - duplicate key")

    # 7. Domain validation
    run_gx(silver_part, [
        gxe.ExpectColumnValuesToBeBetween(column="p_size", min_value=0, strict_min=True),   # > 0
        gxe.ExpectColumnValuesToBeBetween(column="p_retailprice", min_value=0, strict_min=True),             # > 0
    ], "part - domain")

    # 9. Write Silver
    create_silver_table(f"{SILVER}.part", SILVER_PART_SCHEMA, partition_col="ingest_date")   # hidden partition days(ingest_date)
    overwrite_partition(silver_part, f"{SILVER}.part", "ingest_date", batch_date)

    written = spark.table(f"{SILVER}.part").filter(F.col("ingest_date") == F.lit(batch_date)).count()
    print("silver rows:", written, "| expected:", n_bronze_part)
    if written != n_bronze_part:
        raise ValueError("part: số dòng ghi xuống Silver không khớp")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--batch-date",
        required=True,
        type=date.fromisoformat,
        help="YYYY-MM-DD, used as order_date and ingest_date")
    parser.add_argument(
        "--allow-empty-overwrite",
        action="store_true",
        help="Allow overwriting with an empty batch (only when it is confirmed valid)")
    args = parser.parse_args()

    # Config Spark (master, core, catalog, MinIO) do spark-submit truyền vào, xem silver_dag.py
    spark = SparkSession.builder.getOrCreate()

    context = gx.get_context(mode="ephemeral")
    # persist=False: mặc định GX sẽ persist dataframe, mình không dùng cache/persist
    data_source = context.data_sources.add_spark(name="silver_spark", persist=False)
    data_asset = data_source.add_dataframe_asset(name="silver_df")
    batch_definition = data_asset.add_batch_definition_whole_dataframe("whole_df")

    try:
        transform_part(args.batch_date, args.allow_empty_overwrite)
    finally:
        spark.stop()   
