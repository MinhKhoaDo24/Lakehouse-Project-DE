from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ExecutionConfig, ProfileConfig, RenderConfig
from cosmos.constants import ExecutionMode, TestBehavior
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

ingest_lineitem_path = (
    "/workspace/ingestion/ingest_orders_lineitem_tbl.py"
)

silver_lineitem_path = (
    "/workspace/transform/tmp_silver_lineitem.py"
)

spark_submit_config = {
    "conn_id": "spark_default",
    "properties_file": "/workspace/spark/conf/spark-defaults.conf",
    "deploy_mode": "client",
    "driver_memory": "512m",
    "executor_cores": 2,
    "executor_memory": "1g",
    "total_executor_cores": 2,
    "verbose": True,
}

DBT_PROJECT_DIR = Path("/workspace/serving/tpch_gold")

execution_config = ExecutionConfig(
    dbt_executable_path="/workspace/dbt-venv/bin/dbt",
    execution_mode=ExecutionMode.LOCAL,
)

def create_dbt_group(group_id: str, select: list[str]) -> DbtTaskGroup:
    return DbtTaskGroup(
        group_id=group_id,
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
        ),
        profile_config=ProfileConfig(
            profile_name="tpch_gold",
            target_name="local",
            profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
        ),
        execution_config=execution_config,
        render_config=RenderConfig(
            select=select,
            test_behavior=TestBehavior.AFTER_EACH,
        ),
        operator_args={
            "vars": {
                "batch_date": "{{ params.batch_date }}",
            },
        },
    )


with DAG(
    dag_id="dag_lineitem",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
    params={"batch_date": "1995-01-01",
            "process_date": "1995-01-01"},
    max_active_runs=1,
    default_args={
            "owner": "admin",
        }
) as dag:
        
        # Ingest Bảng Lineitem từ Oracle sang Bronze
        bronze_lineitem_ingest = BashOperator(
            task_id="bronze_lineitem_ingest",
            bash_command=(
                f"python {ingest_lineitem_path} "
                "--batch_date '{{ params.batch_date }}' --table lineitem "
            ),
        )

        wait_for_customer_silver_task = ExternalTaskSensor(
            task_id="wait_for_customer_silver_task",
            external_dag_id="dag_customer",
            external_task_id="silver_customer",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=10,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        wait_for_orders_silver_task = ExternalTaskSensor(
            task_id="wait_for_orders_silver_task",
            external_dag_id="dag_orders",
            external_task_id="silver_orders",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=10,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Lineitem sang Silver
        silver_lineitem = SparkSubmitOperator(
            task_id="silver_lineitem",
            application=silver_lineitem_path,
            application_args=["--process_date", "{{ params.process_date }}"],
            **spark_submit_config,
        )

        gold_dim_date = create_dbt_group(
            group_id="gold_dim_date",
            select=["dim_date"],
        )

        waiting_for_dim_customer = ExternalTaskSensor(
            task_id="waiting_for_dim_customer",
            external_dag_id="dag_customer",
            external_task_id="gold_dim_customer_tasks.dim_customer",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        waiting_for_dim_orders = ExternalTaskSensor(
            task_id="waiting_for_dim_orders",
            external_dag_id="dag_orders",
            external_task_id="gold_dim_orders_tasks.dim_orders",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        waiting_for_dim_supplier = ExternalTaskSensor(
            task_id="waiting_for_dim_supplier",
            external_dag_id="dag_supplier",
            external_task_id="gold_dim_supplier_tasks.dim_supplier",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        waiting_for_dim_part = ExternalTaskSensor(
            task_id="waiting_for_dim_part",
            external_dag_id="dag_part",
            external_task_id="gold_dim_part_tasks.dim_part",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Lineitem sang Gold stage
        gold_stag_lineitem_tasks = create_dbt_group(
            group_id="gold_stag_lineitem",
            select=["stg_lineitem"],
        )

        # Bảng Lineitem sang Gold enrich
        gold_enrich_lineitem_tasks = create_dbt_group(
            group_id="gold_enrich_lineitem",
            select=["int_lineitem_enriched"],
        )

        # Bảng Lineitem sang Gold dimension
        gold_fact_lineitem_tasks = create_dbt_group(
            group_id="gold_fact_lineitem",
            select=["fact_lineitem"],
        )

        # Thứ tự task
        [bronze_lineitem_ingest, wait_for_customer_silver_task, wait_for_orders_silver_task] >> silver_lineitem >> gold_stag_lineitem_tasks >> gold_dim_date
        gold_dim_date >> [waiting_for_dim_customer, waiting_for_dim_orders, waiting_for_dim_supplier, waiting_for_dim_part] >>  gold_enrich_lineitem_tasks >> gold_fact_lineitem_tasks

