from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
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
ingest_part_supplier_csv_path =(
    "/workspace/ingestion/ingest_part_supplier_csv.py"
)

with DAG(
    dag_id="dag_bronze_load",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
    params={"batch_date": "1995-01-01"},
    max_active_runs=1,
) as dag:
    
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
            "--table customer"
        ),
    )

    # Bảng Partsupp
    partsupp_ingest = BashOperator(
        task_id="partsupp_ingest",
        bash_command=(
            f"python {ingest_customer_partsupp_tbl_path} "
            "--table partsupp"
        ),
    )

    #Bảng Orders
    orders_ingest = BashOperator(
        task_id="orders_ingest",
        bash_command=(
            f"python {ingest_orders_lineitem_tbl_path} "
            "--batch-date '{{ params.batch_date }}' --table orders"
        ),
    )

    # Bảng Lineitem
    lineitem_ingest = BashOperator(
        task_id="lineitem_ingest",
        bash_command=(
            f"python {ingest_orders_lineitem_tbl_path}"
            "--batch-date '{{ params.batch_date }}' --table lineitem"
        ),
    )

    # 2 file CSV
    part_csv_ingest = BashOperator(
        task_id="part_csv_ingest",
        bash_command=(
            f"python {ingest_part_supplier_csv_path} "
            "--table part "
            "--run-date '{{ ds }}' "
        ),
    )

    supp_csv_ingest = BashOperator(
        task_id="supp_csv_ingest",
        bash_command=(
            f"python {ingest_part_supplier_csv_path} "
            "--table supplier "
            "--run-date '{{ ds }}' "
            ),
        )

    # Thứ tự task
    nation_region_ingest >> customer_ingest >> partsupp_ingest >> orders_ingest >> lineitem_ingest >> part_csv_ingest >> supp_csv_ingest
    