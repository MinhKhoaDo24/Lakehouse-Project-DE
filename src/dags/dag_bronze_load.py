from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.standard.operators.bash import BashOperator

ingest_customer_partsupp_tbl_path = (
    "/workspace/ingestion/ingest_customer_partsupp_tbl.py"
)
ingest_nation_region_tbl_path = (
    "/workspace/ingestion/ingest_nation_region_tbl.py"
)
ingest_orders_lineitem_tbl_path = (
    "/workspace/ingestion/ingest_orders_lineitem_tbl.py"
)

ingest_part_csv_path = (
    "/workspace/ingestion/ingest_part_csv.py"
)

ingest_supplier_csv_path = (
    "/workspace/ingestion/ingest_supplier_csv.py"
)
with DAG(
    dag_id="dag_bronze_load",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
    params={"batch_date": "1995-01-01"},
    max_active_runs=1,
    
) as dag:
    wait_for_part_csv_file_task = S3KeySensor(
        task_id="wait_for_part_csv_file_task",
        aws_conn_id="aws_default",
        bucket_name="landing",
        bucket_key="part/*.csv",
        poke_interval=10,
        timeout=3600,
        wildcard_match=True,
        mode="reschedule"
    )

    wait_for_supplier_csv_file_task = S3KeySensor(
        task_id="wait_for_supplier_csv_file_task",
        aws_conn_id="aws_default",
        bucket_name="landing",
        bucket_key="supplier/*.csv",
        poke_interval=10,
        timeout=3600,
        wildcard_match=True,
        mode="reschedule"
    )

    # Bảng Nation và Region
    nation_region_ingest = BashOperator(
        task_id="nation_region_ingest",
        bash_command=(
            f"python {ingest_nation_region_tbl_path} "
            "--table all"
        ),
    )
    
    # Bảng Customer
    customer_ingest = BashOperator(
        task_id="customer_ingest",
        bash_command=(
            f"python {ingest_customer_partsupp_tbl_path} "
            "--table customer "
            "--ingest-date '{{ params.batch_date }}'"
        ),
    )

    # Bảng Partsupp
    partsupp_ingest = BashOperator(
        task_id="partsupp_ingest",
        bash_command=(
            f"python {ingest_customer_partsupp_tbl_path} "
            "--table partsupp "
            "--ingest-date '{{ params.batch_date }}'"
        ),
    )

    #Bảng Orders
    orders_ingest = BashOperator(
        task_id="orders_ingest",
        bash_command=(
            f"python {ingest_orders_lineitem_tbl_path} "
            "--batch-date '{{ params.batch_date }}' --table orders "
        ),
    )

    # Bảng Lineitem
    lineitem_ingest = BashOperator(
        task_id="lineitem_ingest",
        bash_command=(
            f"python {ingest_orders_lineitem_tbl_path} "
            "--batch-date '{{ params.batch_date }}' --table lineitem "
        ),
    )

    # 2 file CSV
    part_csv_ingest = BashOperator(
        task_id="part_csv_ingest",
        bash_command=(
            f"python {ingest_part_csv_path} "
            "--ingest_date '{{ params.batch_date }}' "
        ),
    )

    supplier_csv_ingest = BashOperator(
        task_id="supp_csv_ingest",
        bash_command=(
            f"python {ingest_supplier_csv_path} "
            "--ingest_date '{{ params.batch_date }}' "
            ),
        )

    # Thứ tự task
    [
        nation_region_ingest >> customer_ingest >> partsupp_ingest >> orders_ingest >> lineitem_ingest,
        wait_for_part_csv_file_task >> part_csv_ingest,
        wait_for_supplier_csv_file_task >> supplier_csv_ingest
    ]
    