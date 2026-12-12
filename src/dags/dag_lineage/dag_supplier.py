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
from utils.alert_slack import slack_notification_on_failure, slack_notification_on_success

ingest_supplier_csv_path = (
    "/workspace/ingestion/ingest_supplier_csv.py"
)

silver_supplier_path = (
    "/workspace/transform/tmp_silver_supplier.py"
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
                "batch_date": "{{ dag_run.conf['batch_date'] }}",
            },
        },
    )


with DAG(
    dag_id="dag_supplier",
    catchup=False,
    max_active_runs=1,
    default_args={
            "owner": "admin",
            "retries": 1,
            "retry_delay": timedelta(minutes=1),
            "on_failure_callback": slack_notification_on_failure
        },
    on_success_callback=slack_notification_on_success,
) as dag:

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
        
        # Ingest Bảng Supplier từ Oracle sang Bronze
        bronze_supplier_ingest = BashOperator(
            task_id="bronze_supplier_ingest",
            bash_command=(
                f"python {ingest_supplier_csv_path} "
                "--ingest_date '{{ dag_run.conf[\"batch_date\"] }}'"
            ),
        )

        wait_for_nation_region_task = ExternalTaskSensor(
            task_id="wait_for_nation_region_task",
            external_dag_id="dag_nation_region",
            external_task_id="silver_nation",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=60,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Supplier sang Silver
        silver_supplier = SparkSubmitOperator(
            task_id="silver_supplier",
            application=silver_supplier_path,
            application_args=["--process_date", "{{ dag_run.conf['process_date'] }}"],
            **spark_submit_config,
        )

        # Bảng Supplier sang Gold stage
        gold_stag_supplier_tasks = create_dbt_group(
            group_id="gold_stag_supplier",
            select=["stg_supplier"],
        )

        # Bảng Supplier sang Gold snapshot
        gold_snap_supplier_tasks = create_dbt_group(
            group_id="gold_snap_supplier",
            select=["snap_supplier"],
        )

        # Bảng Supplier sang Gold dimension
        gold_dim_supplier_tasks = create_dbt_group(
            group_id="gold_dim_supplier",
            select=["dim_supplier"],
        )

        # Thứ tự task
        wait_for_supplier_csv_file_task >> [bronze_supplier_ingest, wait_for_nation_region_task] >> silver_supplier 
        silver_supplier >> gold_stag_supplier_tasks >> gold_snap_supplier_tasks >> gold_dim_supplier_tasks
        

