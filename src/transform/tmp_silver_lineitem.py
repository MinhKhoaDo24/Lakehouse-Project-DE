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
logger = logging.getLogger("lineitem_pipeline")

bronze_lineitem_schema = {
    "l_orderkey": "LongType",
    "l_partkey": "LongType",
    "l_suppkey": "LongType",
    "l_linenumber": "LongType",
    "l_quantity": "DoubleType",
    "l_extendedprice": "DoubleType",
    "l_discount": "DoubleType",
    "l_tax": "DoubleType",
    "l_returnflag": "StringType",
    "l_linestatus": "StringType",
    "l_shipdate": "DateType",
    "l_commitdate": "DateType",
    "l_receiptdate": "DateType",
    "order_date": "DateType",
}

silver_lineitem_schema = {
    "l_orderkey": "LongType",
    "l_partkey": "LongType",
    "l_suppkey": "LongType",
    "l_linenumber": "LongType",
    "l_quantity": "DoubleType",
    "l_extendedprice": "DoubleType",
    "l_discount": "DoubleType",
    "l_tax": "DoubleType",
    "l_returnflag": "StringType",
    "l_linestatus": "StringType",
    "l_shipdate": "DateType",
    "l_commitdate": "DateType",
    "l_receiptdate": "DateType",
    "order_date": "DateType",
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

logger.info("Reading Bronze lineitem data")

bronze_lineitem_df = spark.sql(
    f"""
    SELECT
        l_orderkey,
        l_partkey,
        l_suppkey,
        l_linenumber,
        l_quantity,
        l_extendedprice,
        l_discount,
        l_tax,
        TRIM(l_returnflag) AS l_returnflag,
        TRIM(l_linestatus) AS l_linestatus,
        l_shipdate,
        l_commitdate,
        l_receiptdate,
        order_date
    FROM lakehouse.bronze.lineitem
    WHERE order_date = DATE '{process_date}'
    """
)

bronze_lineitem_df.createOrReplaceTempView(
    "bronze_lineitem"
)

silver_orders_df = spark.sql(
    f"""
    SELECT o_orderkey
    FROM lakehouse.silver.orders
    WHERE order_date = DATE '{process_date}'
    """
)

silver_orders_df.createOrReplaceTempView(
    "silver_orders"
)

silver_partsupp_df = spark.sql(
    f"""
    SELECT
        ps_partkey,
        ps_suppkey
    FROM lakehouse.silver.partsupp
    WHERE ingest_date = DATE '{process_date}'
    """
)

silver_partsupp_df.createOrReplaceTempView(
    "silver_partsupp"
)

invalid_orders_foreign_keys_df = (
    spark.sql(
        """
        SELECT l.l_orderkey
        FROM bronze_lineitem l
        LEFT ANTI JOIN silver_orders o
        ON l.l_orderkey = o.o_orderkey
        """
    )
)

invalid_partsupp_foreign_keys_df = (
    spark.sql(
        """
        SELECT
            l.l_partkey,
            l.l_suppkey
        FROM bronze_lineitem l
        LEFT ANTI JOIN silver_partsupp ps
        ON l.l_partkey = ps.ps_partkey
        AND l.l_suppkey = ps.ps_suppkey
        """
    )
)

logger.info("Bronze lineitem data loaded")

logger.info("Running data quality validation")

null_value_expectations = [
    ex.ExpectColumnValuesToNotBeNull(column=col)
    for col, _ in silver_lineitem_schema.items()
]

data_type_expectations = [
    ex.ExpectColumnValuesToBeOfType(
        column=column,
        type_=datatype
    )
    for column, datatype in bronze_lineitem_schema.items()
]

unique_key_expectations = [
    ex.ExpectCompoundColumnsToBeUnique(
        column_list=["l_orderkey", "l_linenumber"]
    )
]

domain_expectations = [
    ex.ExpectColumnValuesToBeBetween(
        column="l_linenumber",
        min_value=0,
        strict_min=True
    ),
    ex.ExpectColumnValuesToBeBetween(
        column="l_quantity",
        min_value=0,
        strict_min=True
    ),
    ex.ExpectColumnValuesToBeBetween(
        column="l_extendedprice",
        min_value=0
    ),
    ex.ExpectColumnValuesToBeBetween(
        column="l_discount",
        min_value=0,
        max_value=1
    ),
    ex.ExpectColumnValuesToBeBetween(
        column="l_tax",
        min_value=0,
        max_value=1
    ),
    ex.ExpectColumnValuesToBeInSet(
        column="l_returnflag",
        value_set=["R", "A", "N"]
    ),
    ex.ExpectColumnValuesToBeInSet(
        column="l_linestatus",
        value_set=["O", "F"]
    ),
    ex.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="l_shipdate",
        column_B="order_date",
        or_equal=True
    ),
    ex.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="l_receiptdate",
        column_B="l_shipdate",
        or_equal=True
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
    dataframe=bronze_lineitem_df,
    expectations=expectations_list,
    source_table="lineitem",
    raise_on_failure=True
)

result2 = validate(
    dataframe=invalid_orders_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="lineitem",
    raise_on_failure=True
)

result3 = validate(
    dataframe=invalid_partsupp_foreign_keys_df,
    expectations=foreign_key_expectations,
    source_table="lineitem",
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

if not combined_result["success"]:
    raise ValueError(
        f"lineitem data validation failed for {process_date}"
    )

logger.info("Creating Silver namespace and table if not exists")

spark.sql(
    """
    CREATE NAMESPACE IF NOT EXISTS lakehouse.silver
    """
)

spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lakehouse.silver.lineitem(
        l_orderkey LONG,
        l_partkey LONG,
        l_suppkey LONG,
        l_linenumber LONG,
        l_quantity DOUBLE,
        l_extendedprice DOUBLE,
        l_discount DOUBLE,
        l_tax DOUBLE,
        l_returnflag STRING,
        l_linestatus STRING,
        l_shipdate DATE,
        l_commitdate DATE,
        l_receiptdate DATE,
        order_date DATE
    )
    USING iceberg
    PARTITIONED BY (days(order_date))
    """
)

logger.info("Writing lineitem data to Silver")

spark.sql(
    """
    INSERT OVERWRITE lakehouse.silver.lineitem
    SELECT
        l_orderkey,
        l_partkey,
        l_suppkey,
        l_linenumber,
        l_quantity,
        l_extendedprice,
        l_discount,
        l_tax,
        l_returnflag,
        l_linestatus,
        l_shipdate,
        l_commitdate,
        l_receiptdate,
        order_date
    FROM bronze_lineitem
    """
)

logger.info(
    "Bronze to Silver pipeline completed successfully | Process date: %s",
    process_date
)