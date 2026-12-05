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
logger = logging.getLogger("customer_pipeline")

bronze_customer_schema = {
     "c_custkey": "LongType",
    "c_name": "StringType",
    "c_address": "StringType",
    "c_nationkey": "LongType",
    "c_phone": "StringType",
    "c_acctbal": "DoubleType",
    "c_mktsegment": "StringType",
    "ingest_date": "DateType"
}
silver_customer_schema = {
    "c_custkey": "LongType",
    "c_name": "StringType",
    "c_address": "StringType",
    "c_nationkey": "LongType",
    "c_phone": "StringType",
    "c_acctbal": "DoubleType",
    "c_mktsegment": "StringType",
    "ingest_date": "DateType"
}

def validate(
    dataframe: DataFrame,
    expectations: List[ex.Expectation],
    source_table: str,
    raise_on_failure: bool = True) -> Dict:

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

logger.info("Reading Bronze customer data")

bronze_customer_df = spark.sql(
    f"""
    SELECT
            c_custkey ,
            c_name ,
            c_nationkey ,
            c_address,
            TRIM(c_phone) AS c_phone ,
            c_acctbal ,
            Trim(c_mktsegment) AS c_mktsegment ,
            ingest_date
    FROM lakehouse.bronze.customer
    WHERE ingest_date = DATE '{process_date}'
    """
)

bronze_customer_df.createOrReplaceTempView(
    "bronze_customer"
)

silver_nation_df = spark.sql(
    """
    SELECT n_nationkey
    FROM lakehouse.silver.nation
    """
)

silver_nation_df.createOrReplaceTempView(
    "silver_nation"
)

invalid_foreign_keys_df = (
    spark.sql(
        """
        SELECT c.c_nationkey
        FROM bronze_customer c
        LEFT ANTI JOIN silver_nation n
        ON c.c_nationkey = n.n_nationkey
        """
    )
)

logger.info("Bronze customer data loaded")

logger.info("Running data quality validation")

null_value_expectations = [
    ex.ExpectColumnValuesToNotBeNull(column=col)
     for col, _ in silver_customer_schema.items()
]

data_type_expectations = [
    ex.ExpectColumnValuesToBeOfType(
        column=column,
        type_=datatype
    )
    for column, datatype in bronze_customer_schema.items()
]

unique_key_expectations = [
    ex.ExpectColumnValuesToBeUnique(column="c_custkey")
]

# domain_expectations = [
#     ex.ExpectColumnValuesToBeBetween(
#         column="c_mktsegment",
#         value_set=["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]
#     )
# ]

foreign_key_expectations = [
    ex.ExpectTableRowCountToEqual(value=0)
]

expectations_list = (
     null_value_expectations
    + data_type_expectations
    + unique_key_expectations
)

result1 = validate(
    dataframe=bronze_customer_df,
    expectations=expectations_list,
    source_table="customer",
    raise_on_failure=True
)

result2 = validate(
    dataframe=invalid_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="customer",
    raise_on_failure=True
)

combined_result = combine_results(result1, result2)

combined_result = combine_results(
    result1,
    result2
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
        f"Customer data validation failed for {process_date}"
    )

logger.info("Creating Silver namespace and table if not exists")

spark.sql(
    """
    CREATE NAMESPACE IF NOT EXISTS lakehouse.silver
    """
)

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lakehouse.silver.customer(
        c_custkey LONG,
        c_name STRING,
        c_nationkey LONG,
        c_phone STRING,
        c_acctbal DOUBLE,
        c_mktsegment STRING,
        ingest_date DATE
    )
    USING iceberg
    PARTITIONED BY (days(ingest_date))
    """
)

logger.info("Writing customer data to Silver")

spark.sql(
    """
    INSERT OVERWRITE lakehouse.silver.customer
    SELECT
        c_custkey,
        c_name,
        c_nationkey,
        c_phone,
        c_acctbal,
        c_mktsegment,
        ingest_date
    FROM bronze_customer
    """
)

logger.info(
    "Bronze to customer pipeline completed successfully | Process date: %s",
    process_date
)
