from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

APP_DIR = "/opt/airflow/dags/silver_jobs"   # TODO: thư mục chứa các file silver_*.py

# >>> TODO: thay các giá trị <...> bằng đúng config bạn đang dùng ở bronze <<<
SPARK_CONF = {
    # phân bổ core: 1 application chỉ dùng tối đa 4 core
    "spark.cores.max": "4",
    "spark.executor.cores": "2",
    "spark.executor.memory": "1280m",
    "spark.dynamicAllocation.enabled": "false",
    "spark.sql.shuffle.partitions": "16",
}

# TODO: đúng version Iceberg / Spark (hoặc bỏ nếu jar đã nằm sẵn trong Spark)
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:<version>,org.apache.iceberg:iceberg-aws-bundle:<version>"


def silver_job(job_name: str, with_batch_date: bool = True) -> SparkSubmitOperator:
    """
    Build the SparkSubmitOperator of one Silver job.

    Args:
        job_name: File name (without .py) in APP_DIR, e.g. "silver_orders".
        with_batch_date: Pass --batch-date to the job (False for REGION / NATION).

    Returns:
        The operator (client mode, 1 slot of spark_pool).
    """
    args = ["--batch-date", "{{ params.batch_date }}"] if with_batch_date else []
    return SparkSubmitOperator(
        task_id=job_name,
        application=f"{APP_DIR}/{job_name}.py",
        name=job_name,
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
        packages=PACKAGES,
        application_args=args,
        pool="spark_pool",
        retries=0,
    )


with DAG(
    dag_id="bronze_to_silver",
    ###start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"batch_date": "1995-01-03"},
    tags=["medallion", "silver"],
) as dag:
    region_nation = silver_job("silver_region_nation", with_batch_date=False)
    customer_supplier_part = silver_job("silver_customer_supplier_part")
    partsupp = silver_job("silver_partsupp")
    orders = silver_job("silver_orders")
    lineitem = silver_job("silver_lineitem")

    # REGION -> NATION -> CUSTOMER/SUPPLIER/PART -> PARTSUPP -> ORDERS -> LINEITEM
    region_nation >> customer_supplier_part >> partsupp >> orders >> lineitem