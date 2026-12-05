import argparse
import logging
from pyspark.sql import DataFrame, SparkSession
from typing import List, Dict
from great_expectations import expectations as ex
import great_expectations as gx

parser = argparse.ArgumentParser()
parser.add_argument(
    "--process_date",
    required=True
)

args = parser.parse_args()
process_date = args.process_date

spark = (
    SparkSession.builder
    .appName("bronze-to-silver")
    .master("spark://spark-master:7077")
    .config("spark.executor.cores", "1")
    .config("spark.executor.memory", "1g")
    .config("spark.cores.max", "3")
    .config("spark.driver.cores", "1")
    .config("spark.driver.memory", "512m")
    .getOrCreate()
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("partsupp_pipeline")

bronze_partsupp_schema = {
    "ps_partkey": "LongType",
    "ps_suppkey": "LongType",
    "ps_availqty": "LongType",
    "ps_supplycost": "DoubleType",
    "ingest_date": "DateType",
}

silver_partsupp_schema = {
    "ps_partkey": "LongType",
    "ps_suppkey": "LongType",
    "ps_availqty": "LongType",
    "ps_supplycost": "DoubleType",
    "ingest_date": "DateType",
}


def validate(
    dataframe: DataFrame,
    expectations: List[ex.Expectation],
    source_table: str,
    raise_on_failure: bool = True
) -> Dict:

    logger.info("Starting Great Expectations validation")

    context = gx.get_context(mode="ephemeral")

    datasource = context.data_sources.add_spark("bronze")
    data_asset = datasource.add_dataframe_asset(f"bronze.{source_table}")
    batch_definition = data_asset.add_batch_definition_whole_dataframe(
        f"bronze_{source_table}_batch_definition"
    )

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": dataframe}
    )

    suite = gx.ExpectationSuite(
        name=f"{source_table}_suite",
        expectations=expectations
    )

    validator = context.get_validator(
        batch=batch,
        expectation_suite=suite
    )

    result = validator.validate()
    result_dict = result.to_json_dict()

    statistics = result_dict["statistics"]

    logger.info(
        "Validation completed | Success: %s | Evaluated: %s | Successful: %s | Failed: %s",
        result_dict["success"],
        statistics["evaluated_expectations"],
        statistics["successful_expectations"],
        statistics["unsuccessful_expectations"]
    )

    if not result_dict["success"]:
        for expectation_result in result_dict["results"]:
            if not expectation_result["success"]:
                config = expectation_result["expectation_config"]
                validation = expectation_result["result"]

                logger.error(
                    "Expectation failed | Type: %s | Column: %s | Result: %s",
                    config["type"],
                    config["kwargs"].get("column", "N/A"),
                    validation
                )

        if raise_on_failure:
            raise ValueError(
                f"{source_table} data validation failed for {process_date}"
            )
    else:
        logger.info("All data quality expectations passed")

    return result_dict


def combine_results(*results: Dict) -> Dict:
    combined_result = {
        "success": all(result["success"] for result in results),
        "statistics": {
            "evaluated_expectations": sum(
                result["statistics"]["evaluated_expectations"]
                for result in results
            ),
            "successful_expectations": sum(
                result["statistics"]["successful_expectations"]
                for result in results
            ),
            "unsuccessful_expectations": sum(
                result["statistics"]["unsuccessful_expectations"]
                for result in results
            )
        },
        "results": [
            item
            for result in results
            for item in result["results"]
        ]
    }

    return combined_result


logger.info("Starting Bronze to Silver pipeline | Process date: %s", process_date)

logger.info("Reading Bronze partsupp data")

bronze_partsupp_df = spark.sql(
    f"""
    SELECT
        ps_partkey,
        ps_suppkey,
        ps_availqty,
        ps_supplycost,
        ingest_date
    FROM lakehouse.bronze.partsupp
    WHERE ingest_date = DATE '{process_date}'
    """
)

bronze_partsupp_df.createOrReplaceTempView(
    "bronze_partsupp"
)

silver_part_df = spark.sql(
    f"""
    SELECT p_partkey
    FROM lakehouse.silver.part
    WHERE ingest_date = DATE '{process_date}'
    """
)

silver_part_df.createOrReplaceTempView(
    "silver_part"
)

silver_supplier_df = spark.sql(
    f"""
    SELECT s_suppkey
    FROM lakehouse.silver.supplier
    WHERE ingest_date = DATE '{process_date}'
    """
)

silver_supplier_df.createOrReplaceTempView(
    "silver_supplier"
)

invalid_part_foreign_keys_df = (
    spark.sql(
        """
        SELECT ps.ps_partkey
        FROM bronze_partsupp ps
        LEFT ANTI JOIN silver_part p
        ON ps.ps_partkey = p.p_partkey
        """
    )
)

invalid_supplier_foreign_keys_df = (
    spark.sql(
        """
        SELECT ps.ps_suppkey
        FROM bronze_partsupp ps
        LEFT ANTI JOIN silver_supplier s
        ON ps.ps_suppkey = s.s_suppkey
        """
    )
)

logger.info("Bronze partsupp data loaded")

logger.info("Running data quality validation")

null_value_expectations = [
    ex.ExpectColumnValuesToNotBeNull(column=col)
    for col, _ in silver_partsupp_schema.items()
]

data_type_expectations = [
    ex.ExpectColumnValuesToBeOfType(
        column=column,
        type_=datatype
    )
    for column, datatype in silver_partsupp_schema.items()
]

unique_key_expectations = [
    ex.ExpectCompoundColumnsToBeUnique(
        column_list=["ps_partkey", "ps_suppkey"]
    )
]

domain_expectations = [
    ex.ExpectColumnValuesToBeBetween(
        column="ps_availqty",
        min_value=0
    ),
    ex.ExpectColumnValuesToBeBetween(
        column="ps_supplycost",
        min_value=0,
        strict_min=True
    )
]

foreign_key_expectations = [
    ex.ExpectTableRowCountToEqual(value=0)
]

expectations_list = (
    null_value_expectations
    + data_type_expectations
    + unique_key_expectations
    + domain_expectations
)

result1 = validate(
    dataframe=bronze_partsupp_df,
    expectations=expectations_list,
    source_table="partsupp",
    raise_on_failure=True
)

result2 = validate(
    dataframe=invalid_part_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="partsupp",
    raise_on_failure=True
)

result3 = validate(
    dataframe=invalid_supplier_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="partsupp",
    raise_on_failure=True
)

combined_result = combine_results(
    result1,
    result2,
    result3
)

statistics = combined_result["statistics"]

logger.info(
    "Final validation | Success: %s | Evaluated: %s | Successful: %s | Failed: %s",
    combined_result["success"],
    statistics["evaluated_expectations"],
    statistics["successful_expectations"],
    statistics["unsuccessful_expectations"]
)

if not combined_result["success"]:
    raise ValueError(
        f"partsupp data validation failed for {process_date}"
    )

logger.info("Creating Silver namespace and table if not exists")

spark.sql(
    """
    CREATE NAMESPACE IF NOT EXISTS lakehouse.silver
    """
)

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lakehouse.silver.partsupp(
        ps_partkey LONG,
        ps_suppkey LONG,
        ps_availqty LONG,
        ps_supplycost DOUBLE,
        ingest_date DATE
    )
    USING iceberg
    PARTITIONED BY (days(ingest_date))
    """
)

logger.info("Writing partsupp data to Silver")

spark.sql(
    """
    INSERT OVERWRITE lakehouse.silver.partsupp
    SELECT
        ps_partkey,
        ps_suppkey,
        ps_availqty,
        ps_supplycost,
        ingest_date
    FROM bronze_partsupp
    """
)

logger.info(
    "Bronze to Silver pipeline completed successfully | Process date: %s",
    process_date
)