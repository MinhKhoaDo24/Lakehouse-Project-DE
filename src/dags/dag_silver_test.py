from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

silver_customer_path = (
    "/workspace/transform/silver_customer.py"
)
silver_nation_region_tbl_path = (
    "/workspace/transform/silver_region_nation.py"
)
silver_orders_path = (
    "/workspace/transform/silver_orders.py"
)
silver_lineitem_tbl_path = (
    "/workspace/transform/silver_lineitem.py"
)
silver_part_path = (
    "/workspace/transform/silver_part.py"
)
silver_partsupp_path = (
    "/workspace/transform/silver_partsupp.py"
)
silver_supplier_path = (
    "/workspace/transform/silver_supplier.py"
)

spark_submit_config = {
    "conn_id": "spark_default",
    "properties_file": "/workspace/spark/conf/spark-defaults.conf",
    "deploy_mode": "client",
    "driver_memory": "2g",
    "verbose": True,
}
spark_small = {
    **spark_submit_config,
    "executor_cores": 1,
    "executor_memory": "1g",
    "total_executor_cores": 1,
}

spark_medium = {
    **spark_submit_config,
    "executor_cores": 2,
    "executor_memory": "1g",
    "total_executor_cores": 2,
}

spark_large = {
    **spark_submit_config,
    "executor_cores": 2,
    "executor_memory": "1g",
    "total_executor_cores": 4,
}

with DAG(
    dag_id="dag_bronze_to_silver",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
    params={"batch_date": "1995-01-01"},
    max_active_runs=1,
    default_args={
        "owner": "admin",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    }
) as dag: 

    # Bảng Nation và Region
    silver_nation_region = SparkSubmitOperator(
        task_id="silver_nation_region",
        application=silver_nation_region_tbl_path,
        **spark_small,
        )

    # Bảng Customer
    silver_customer = SparkSubmitOperator(
        task_id="silver_customer",
        application=silver_customer_path,
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_medium,
        )

    # Bảng Part
    silver_part = SparkSubmitOperator(
        task_id="silver_part",
        application=silver_part_path,
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_medium,
        )

    # Bảng PartSupp
    silver_partsupp = SparkSubmitOperator(
        task_id="silver_partsupp",
        application=silver_partsupp_path,
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_medium,
        )

    # Bảng Supplier
    silver_supplier = SparkSubmitOperator(
        task_id="silver_supplier",
        application=silver_supplier_path,
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_medium,
        )

    silver_orders = SparkSubmitOperator(
        task_id="silver_orders",
        application=silver_orders_path,
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_medium,
        )

    silver_lineitem = SparkSubmitOperator(
        task_id="silver_lineitem",
        application=silver_lineitem_tbl_path, 
        application_args=["--batch-date", "{{ params.batch_date }}"],
        **spark_large,
        )

    silver_nation_region >> silver_customer
    silver_customer >> silver_part
    silver_part >>  silver_supplier
    silver_supplier >> silver_partsupp
    silver_partsupp >> silver_orders
    silver_orders >> silver_lineitem