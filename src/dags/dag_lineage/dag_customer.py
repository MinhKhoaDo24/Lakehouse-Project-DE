from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ExecutionConfig, ProfileConfig, RenderConfig
from cosmos.constants import ExecutionMode, TestBehavior
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

ingest_customer_partsupp_tbl_path = (
    "/workspace/ingestion/ingest_customer_partsupp_tbl.py"
)

silver_customer_partsupp_tbl_path = (
    "/workspace/transform/tmp_silver_customer.py"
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
    dag_id="dag_customer",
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

        # Ingest Bảng Customer từ Oracle sang Bronze
        bronze_customer_ingest = BashOperator(
            task_id="bronze_customer_ingest",
            bash_command=(
                f"python {ingest_customer_partsupp_tbl_path} "
                "--table customer "
                "--ingest_date '{{ params.batch_date }}'"
            ),
        )

        wait_for_nation_region_task = ExternalTaskSensor(
            task_id="wait_for_nation_region_task",
            external_dag_id="dag_nation_region",
            external_task_id="silver_nation",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Customer sang Silver
        silver_customer = SparkSubmitOperator(
            task_id="silver_customer",
            application=silver_customer_partsupp_tbl_path,
            application_args=["--process_date", "{{ params.process_date }}"],
            **spark_submit_config,
        )

        # Bảng Customer sang Gold stage
        gold_stag_customer_tasks = create_dbt_group(
            group_id="gold_stag_customer",
            select=["stg_customer"],
        )

        # Bảng Customer sang Gold snapshot
        gold_snap_customer_tasks = create_dbt_group(
            group_id="gold_snap_customer",
            select=["snap_customer"],
        )

        # Bảng Customer sang Gold dimension
        gold_dim_customer_tasks = create_dbt_group(
            group_id="gold_dim_customer",
            select=["dim_customer"],
        )

        # Thứ tự task
        [bronze_customer_ingest, wait_for_nation_region_task] >> silver_customer >> gold_stag_customer_tasks >> gold_snap_customer_tasks >> gold_dim_customer_tasks

