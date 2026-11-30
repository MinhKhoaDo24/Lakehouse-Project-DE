import argparse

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

    # 2. Data type so sánh trực tiếp với schema Spark 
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


def overwrite_full(
        df: DataFrame,
        table: str) -> None:
    """
    Replace the whole table with df (used for small tables such as NATION and REGION).

    Args:
        df: DataFrame to write.
        table: Full table name.

    Returns:
        None.
    """
    (df.writeTo(table)
       .option("check-nullability", "false")
       .overwrite(F.lit(True)))


BRONZE_REGION_SCHEMA = {
    "r_regionkey": "decimal(38,0)",
    "r_name": "string",
    "r_comment": "string",
}


SILVER_REGION_SCHEMA = {
    "r_regionkey": "decimal(38,0)",
    "r_name": "string",
}


BRONZE_NATION_SCHEMA = {
    "n_nationkey": "decimal(38,0)",
    "n_name": "string",
    "n_regionkey": "decimal(38,0)",
    "n_comment": "string",
}


SILVER_NATION_SCHEMA = {
    "n_nationkey": "decimal(38,0)",
    "n_name": "string",
    "n_regionkey": "decimal(38,0)",
}


def transform_region(
        allow_empty):
    """
    Transform REGION from Bronze to Silver (uses the global spark created in __main__).
    REGION: full read, full overwrite (no partition).

    Args:
        allow_empty: If False, fail when Bronze has 0 rows. If True, allow an empty overwrite.

    Returns:
        None. Raises an exception (and writes nothing) if any check fails.
    """
    # 1. Read Bronze
    # Bronze: bảng nhỏ, đọc toàn bộ (full)
    bronze_region = spark.table(f"{BRONZE}.region")
    n_bronze_region = bronze_region.count()
    print("bronze rows:", n_bronze_region)

    if n_bronze_region == 0 and not allow_empty:
        raise ValueError("Bronze region rỗng. Chỉ cho phép khi --allow-empty-overwrite")

    # 2. Input schema validation
    check_schema(bronze_region, 
                 BRONZE_REGION_SCHEMA, 
                 "region - input")

    # 3. Transform
    silver_region = (
        bronze_region
        .select(*SILVER_REGION_SCHEMA)   # bỏ r_comment
    )
    silver_region = normalize(silver_region, 
                              rtrim_cols=["r_name"], 
                              trim_cols=[])

    # 4. Output schema validation + reconciliation
    check_schema(silver_region, 
                 SILVER_REGION_SCHEMA, 
                 "region - output")

    # Reconciliation: bronze scoped count = transformed count
    run_gx(silver_region, 
           [gxe.ExpectTableRowCountToEqual(value=n_bronze_region)], 
           "region - reconciliation")

    # 5. NULL / empty string
    # Tất cả cột đều NOT NULL -> không fill, không drop, có NULL là fail
    EMPTY_COLS = ["r_name"]   # name / status / phone / categorical
    expectations = [
        gxe.ExpectColumnValuesToNotBeNull(column=c)
        for c in silver_region.columns
    ]
    expectations += [
        gxe.ExpectColumnValuesToNotMatchRegex(column=c, regex=r"^\s*$")
        for c in EMPTY_COLS
    ]
    run_gx(silver_region, expectations, "region - null & empty")

    # 6. Duplicate natural key
    # Natural key không được trùng (không dùng dropDuplicates)
    run_gx(silver_region, 
           [gxe.ExpectColumnValuesToBeUnique(column="r_regionkey")], 
           "region - duplicate key")

    # 9. Write Silver
    create_silver_table(
        f"{SILVER}.region", 
        SILVER_REGION_SCHEMA)
    overwrite_full(silver_region, f"{SILVER}.region")

    written = spark.table(f"{SILVER}.region").count()
    print("silver rows:", 
          written, "| expected:", 
          n_bronze_region)
    
    if written != n_bronze_region:
        raise ValueError("region: số dòng ghi xuống Silver không khớp")


def transform_nation(
        allow_empty):
    """
    Transform NATION from Bronze to Silver 
    NATION: full read, full overwrite (no partition). FK -> REGION (Silver).

    Args:
        allow_empty: If False, fail when Bronze has 0 rows. If True, allow an empty overwrite.

    Returns:
        None. Raises an exception (and writes nothing) if any check fails.
    """
    # 1. Read Bronze
    # Bronze: bảng nhỏ, đọc toàn bộ (full)
    bronze_nation = spark.table(f"{BRONZE}.nation")
    n_bronze_nation = bronze_nation.count()
    print("bronze rows:", n_bronze_nation)

    if n_bronze_nation == 0 and not allow_empty:
        raise ValueError("Bronze nation rỗng. Chỉ cho phép khi --allow-empty-overwrite")

    # 2. Input schema validation
    check_schema(bronze_nation, BRONZE_NATION_SCHEMA, "nation - input")

    # 3. Transform
    silver_nation = (
        bronze_nation
        .select(*SILVER_NATION_SCHEMA)   # bỏ n_comment
    )
    silver_nation = normalize(silver_nation, rtrim_cols=["n_name"], trim_cols=[])

    # 4. Output schema validation + reconciliation
    check_schema(silver_nation, SILVER_NATION_SCHEMA, "nation - output")

    # Reconciliation: bronze scoped count = transformed count
    run_gx(silver_nation, [gxe.ExpectTableRowCountToEqual(value=n_bronze_nation)], "nation - reconciliation")

    # 5. NULL / empty string
    # Tất cả cột đều NOT NULL -> không fill, không drop, có NULL là fail
    EMPTY_COLS = ["n_name"]   # name / status / phone / categorical
    expectations = [
        gxe.ExpectColumnValuesToNotBeNull(column=c)
        for c in silver_nation.columns
    ]
    expectations += [
        gxe.ExpectColumnValuesToNotMatchRegex(column=c, regex=r"^\s*$")
        for c in EMPTY_COLS
    ]
    run_gx(silver_nation, expectations, "nation - null & empty")

    # 6. Duplicate natural key
    # Natural key không được trùng (không dùng dropDuplicates)
    run_gx(silver_nation, [gxe.ExpectColumnValuesToBeUnique(column="n_nationkey")], "nation - duplicate key")

    # 8. Referential integrity
    # Parent đọc từ Silver (đã validate), đúng partition / snapshot của batch
    parent_region = spark.table(f"{SILVER}.region")
    check_fk(silver_nation, 
             ["n_regionkey"], 
             parent_region, 
             ["r_regionkey"], 
             "nation.n_regionkey -> region")

    # 9. Write Silver
    create_silver_table(f"{SILVER}.nation", SILVER_NATION_SCHEMA)

    overwrite_full(silver_nation, f"{SILVER}.nation")

    written = spark.table(f"{SILVER}.nation").count()
    print("silver rows:", written, "| expected:", n_bronze_nation)
    if written != n_bronze_nation:
        raise ValueError("nation: row is wrong")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--allow-empty-overwrite",
        action="store_true",
        help="Allow overwriting with an empty batch (only when it is confirmed valid)")
    args = parser.parse_args()

    # Config Spark (master, core, catalog, MinIO) do spark-submit truyền vào
    spark = SparkSession.builder.getOrCreate()

    context = gx.get_context(mode="ephemeral")
    # persist=False: mặc định GX sẽ persist dataframe,không dùng cache/persist
    data_source = context.data_sources.add_spark(
        name="silver_spark", 
        persist=False)
    
    data_asset = data_source.add_dataframe_asset(name="silver_df")
    batch_definition = data_asset.add_batch_definition_whole_dataframe("whole_df")

    try:
        transform_region(args.allow_empty_overwrite)
        transform_nation(args.allow_empty_overwrite)
    finally:
        spark.stop()   
