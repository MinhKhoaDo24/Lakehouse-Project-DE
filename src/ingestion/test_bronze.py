"""Validate and transform SUPPLIER from Bronze to Silver using GX Core 1.x."""

import argparse
from datetime import date

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame, SparkSession, functions as F


CATALOG = "lakehouse"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"

BRONZE_SUPPLIER_SCHEMA = {
    "s_suppkey": "bigint",
    "s_name": "string",
    "s_address": "string",
    "s_nationkey": "bigint",
    "s_phone": "string",
    "s_acctbal": "double",
    "ingest_date": "date",
}

SILVER_SUPPLIER_SCHEMA = {
    "s_suppkey": "bigint",
    "s_name": "string",
    "s_nationkey": "bigint",
    "s_phone": "string",
    "s_acctbal": "double",
    "ingest_date": "date",
}

EMPTY_COLS = ["s_name", "s_phone"]


def create_validation_definition(
    context,
    batch_definition,
    name: str,
    expectations: list,
):
    """Register an Expectation Suite and link it to a Batch Definition."""
    suite = context.suites.add(
        gx.ExpectationSuite(name=f"{name}_suite")
    )

    for expectation in expectations:
        suite.add_expectation(expectation)

    validation_definition = gx.ValidationDefinition(
        name=name,
        data=batch_definition,
        suite=suite,
    )

    return context.validation_definitions.add(validation_definition)


def setup_gx(context):
    """Configure GX objects once per job, before supplying runtime data."""
    data_source = context.data_sources.add_spark(
        name="silver_spark",
        persist=False,
    )

    # Separate assets to identify the stage being validated.
    bronze_asset = data_source.add_dataframe_asset(
        name="bronze_supplier"
    )
    silver_asset = data_source.add_dataframe_asset(
        name="silver_supplier"
    )

    bronze_batch_definition = (
        bronze_asset.add_batch_definition_whole_dataframe("whole_dataframe")
    )
    silver_batch_definition = (
        silver_asset.add_batch_definition_whole_dataframe("whole_dataframe")
    )

    # Bronze: ensure there are no missing or unexpected columns.
    bronze_validation = create_validation_definition(
        context,
        bronze_batch_definition,
        "supplier_bronze_schema",
        [
            gxe.ExpectTableColumnsToMatchSet(
                column_set=list(BRONZE_SUPPLIER_SCHEMA),
                exact_match=True,
            ),
        ],
    )

    # Silver: schema and reconciliation. The expected row count is dynamic.
    silver_contract_validation = create_validation_definition(
        context,
        silver_batch_definition,
        "supplier_silver_contract",
        [
            gxe.ExpectTableColumnsToMatchSet(
                column_set=list(SILVER_SUPPLIER_SCHEMA),
                exact_match=True,
            ),
            gxe.ExpectTableRowCountToEqual(
                value={"$PARAMETER": "bronze_row_count"},
            ),
        ],
    )

    # Silver: rules that apply to individual records.
    quality_expectations = [
        gxe.ExpectColumnValuesToNotBeNull(column=column)
        for column in SILVER_SUPPLIER_SCHEMA
    ]

    quality_expectations.extend(
        gxe.ExpectColumnValuesToNotMatchRegex(
            column=column,
            regex=r"^\s*$",
        )
        for column in EMPTY_COLS
    )

    quality_expectations.append(
        gxe.ExpectColumnValuesToBeUnique(column="s_suppkey")
    )

    silver_quality_validation = create_validation_definition(
        context,
        silver_batch_definition,
        "supplier_silver_quality",
        quality_expectations,
    )

    return (
        bronze_validation,
        silver_contract_validation,
        silver_quality_validation,
    )


def run_gx(
    df: DataFrame,
    validation_definition,
    expectation_parameters: dict | None = None,
) -> None:
    """Run a registered Suite via its Validation Definition; fail on error."""
    result = validation_definition.run(
        batch_parameters={"dataframe": df},
        expectation_parameters=expectation_parameters,
    )

    step = validation_definition.name

    if not result.success:
        failed = [item for item in result.results if not item.success]

        for item in failed:
            print("FAILED:", item.expectation_config)
            print("RESULT:", item.result)
            print("EXCEPTION:", item.exception_info)

        raise ValueError(
            f"[{step}] validation failed "
            f"({len(failed)} failed expectation(s))"
        )

    print(f"[{step}] OK: {result.statistics}")


def check_data_types(
    df: DataFrame,
    expected: dict,
    step: str,
) -> None:
    """Check exact Spark types, including decimal precision and scale."""
    actual = {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }

    wrong = {
        column: {"expected": data_type, "actual": actual.get(column)}
        for column, data_type in expected.items()
        if actual.get(column) != data_type
    }

    if wrong:
        raise ValueError(f"[{step}] wrong data types: {wrong}")

    print(f"[{step}] data types OK")


def normalize(
    df: DataFrame,
    rtrim_cols=(),
    trim_cols=(),
) -> DataFrame:
    """Remove Oracle CHAR padding as specified by the caller."""
    for column in rtrim_cols:
        df = df.withColumn(column, F.rtrim(F.col(column)))

    for column in trim_cols:
        df = df.withColumn(column, F.trim(F.col(column)))

    return df


def check_fk(
    child: DataFrame,
    child_cols: list,
    parent: DataFrame,
    parent_cols: list,
    step: str,
) -> None:
    """Reject child rows without a matching parent using Spark left_anti."""
    if not child_cols or len(child_cols) != len(parent_cols):
        raise ValueError(f"[{step}] invalid foreign key definition")

    child_alias = child.alias("child")
    parent_keys = parent.select(*parent_cols).alias("parent")

    conditions = [
        child_alias[child_col] == parent_keys[parent_col]
        for child_col, parent_col in zip(child_cols, parent_cols)
    ]

    orphans = child_alias.join(
        parent_keys,
        on=conditions,
        how="left_anti",
    )

    n_orphans = orphans.count()

    if n_orphans > 0:
        orphans.select(*child_cols).distinct().show(10, truncate=False)
        raise ValueError(f"[{step}] {n_orphans} orphan row(s)")

    print(f"[{step}] OK - no orphan")


def create_silver_table(
    spark: SparkSession,
    table: str,
    schema: dict,
    partition_col: str | None = None,
) -> None:
    """Create the Iceberg table from the schema contract if absent."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER}")

    columns = ",\n  ".join(
        f"{column} {data_type} NOT NULL"
        for column, data_type in schema.items()
    )

    partition = (
        f"PARTITIONED BY (days({partition_col}))"
        if partition_col
        else ""
    )

    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} (\n"
        f"  {columns}\n"
        f") USING iceberg {partition}"
    )


def overwrite_partition(
    df: DataFrame,
    table: str,
    partition_col: str,
    batch_date: date,
) -> None:
    """Overwrite only the requested day, including an authorized empty batch."""
    (
        df.writeTo(table)
        .option("check-nullability", "false")
        .overwrite(F.col(partition_col) == F.lit(batch_date))
    )


def transform_supplier(
    spark: SparkSession,
    batch_date: date,
    allow_empty: bool,
    bronze_validation,
    silver_contract_validation,
    silver_quality_validation,
) -> None:
    """Validate Bronze, transform, validate Silver, then overwrite one day."""
    # 1. Read only the requested Bronze batch.
    bronze_supplier = (
        spark.table(f"{BRONZE}.supplier")
        .filter(F.col("ingest_date") == F.lit(batch_date))
    )

    n_bronze = bronze_supplier.count()
    print("bronze rows:", n_bronze)

    if n_bronze == 0 and not allow_empty:
        raise ValueError(
            f"Bronze supplier rỗng cho batch {batch_date}. "
            "Chỉ cho phép khi --allow-empty-overwrite"
        )

    # 2. Validate Bronze columns and exact Spark types.
    run_gx(bronze_supplier, bronze_validation)
    check_data_types(
        bronze_supplier,
        BRONZE_SUPPLIER_SCHEMA,
        "supplier - input",
    )

    # 3. Transform: project the Silver contract and normalize CHAR padding.
    silver_supplier = normalize(
        bronze_supplier.select(*SILVER_SUPPLIER_SCHEMA),
        trim_cols=EMPTY_COLS,
    )

    # 4. Validate Silver columns and reconcile row count with Bronze.
    run_gx(
        silver_supplier,
        silver_contract_validation,
        expectation_parameters={"bronze_row_count": n_bronze},
    )
    check_data_types(
        silver_supplier,
        SILVER_SUPPLIER_SCHEMA,
        "supplier - output",
    )

    # 5. Record-level expectations: NOT NULL, nonblank strings and unique key.
    # An authorized empty batch has no rows that can violate these rules;
    # schema and reconciliation have still been validated above.
    if n_bronze > 0:
        run_gx(silver_supplier, silver_quality_validation)
    else:
        print("[supplier_silver_quality] SKIPPED - authorized empty batch")

    # 6. Referential integrity against the existing Silver NATION table.
    # Match the original job's parent-table scope.
    parent_nation = spark.table(f"{SILVER}.nation")
    check_fk(
        silver_supplier,
        ["s_nationkey"],
        parent_nation,
        ["n_nationkey"],
        "supplier.s_nationkey -> nation",
    )

    # 7. Write only after all pre-write validations pass.
    target_table = f"{SILVER}.supplier"

    create_silver_table(
        spark,
        target_table,
        SILVER_SUPPLIER_SCHEMA,
        partition_col="ingest_date",
    )

    overwrite_partition(
        silver_supplier,
        target_table,
        "ingest_date",
        batch_date,
    )

    # 8. Post-write reconciliation. Failure here does not undo the write.
    written = (
        spark.table(target_table)
        .filter(F.col("ingest_date") == F.lit(batch_date))
        .count()
    )

    print("silver rows:", written, "| expected:", n_bronze)

    if written != n_bronze:
        raise ValueError("supplier: số dòng ghi xuống Silver không khớp")


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        required=True,
        type=date.fromisoformat,
        help="YYYY-MM-DD, used as ingest_date",
    )
    parser.add_argument(
        "--allow-empty-overwrite",
        action="store_true",
        help="Allow overwriting with an empty batch (only when confirmed valid)",
    )

    args = parser.parse_args()

    # Spark catalog, Iceberg and storage configuration come from spark-submit.
    spark = SparkSession.builder.getOrCreate()

    try:
        # Fresh, in-memory configuration per spark-submit job.
        context = gx.get_context(mode="ephemeral")

        (
            bronze_validation,
            silver_contract_validation,
            silver_quality_validation,
        ) = setup_gx(context)

        transform_supplier(
            spark=spark,
            batch_date=args.batch_date,
            allow_empty=args.allow_empty_overwrite,
            bronze_validation=bronze_validation,
            silver_contract_validation=silver_contract_validation,
            silver_quality_validation=silver_quality_validation,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
