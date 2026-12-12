import argparse
import logging
import os
from pyspark.sql import DataFrame, SparkSession
from typing import Any, Dict, List
from great_expectations import expectations as ex
import great_expectations as gx
from slack.web.client import WebClient

def build_data_quality_message(
    table_name: str,
    process_date: str,
    combined_result: Dict[str, Any],
) -> str:
    """Build a Slack summary containing every evaluated expectation."""
    statistics = combined_result["statistics"]
    lines = [
        f":bar_chart: *Data Quality Report — {table_name}*",
        f"*Process date:* `{process_date}`",
        (
            f"*Summary:* {statistics['successful_expectations']}/"
            f"{statistics['evaluated_expectations']} checks passed; "
            f"{statistics['unsuccessful_expectations']} failed"
        ),
        "*Checks:*",
    ]

    for item in combined_result["results"]:
        config = item.get("expectation_config") or {}
        kwargs = config.get("kwargs") or {}
        result = item.get("result") or {}

        status = "PASS" if item.get("success") else "FAIL"
        line = f"- {status}: {config.get('type', 'Unknown check')}"
        column = kwargs.get("column")
        if column:
            line += f" | column: {column}"

        unexpected_count = result.get("unexpected_count")
        if unexpected_count is not None:
            line += f" | unexpected rows: {unexpected_count}"

        unexpected_percent = result.get("unexpected_percent")
        if unexpected_percent is not None:
            try:
                line += f" ({float(unexpected_percent):.2f}%)"
            except (TypeError, ValueError):
                line += f" ({unexpected_percent}%)"

        lines.append(line)

    message = "\n".join(lines)
    if len(message) > 2900:
        message = message[:2870] + "\n... (report truncated)"
    return message


def send_data_quality_report(message: str) -> None:
    """Send the report from this Spark driver directly to Slack."""
    token = os.getenv("SLACK_TOKEN")
    if not token:
        logger.warning("SLACK_TOKEN is missing; skipping data quality Slack report")
        return

    channel = os.getenv("SLACK_CHANNEL", "#test_pp")
    try:
        WebClient(token=token).chat_postMessage(
            channel=channel,
            text=message,
            mrkdwn=True,
        )
        logger.info("Data quality report sent to Slack channel %s", channel)
    except Exception as exc:
        logger.error("Failed to send data quality Slack report: %s", exc)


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
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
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
    raise_on_failure=False
)

result2 = validate(
    dataframe=invalid_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="customer",
    raise_on_failure=False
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

send_data_quality_report(
    build_data_quality_message("customer", process_date, combined_result)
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
