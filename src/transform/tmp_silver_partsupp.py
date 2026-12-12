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
    raise_on_failure=False
)

result2 = validate(
    dataframe=invalid_part_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="partsupp",
    raise_on_failure=False
)

result3 = validate(
    dataframe=invalid_supplier_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="partsupp",
    raise_on_failure=False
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

send_data_quality_report(
    build_data_quality_message("partsupp", process_date, combined_result)
)

if not combined_result["success"]:
    raise ValueError(
        f"Partsupp data validation failed for {process_date}"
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