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

### Path ingest bảng part từ CSV sang Bronze
ingest_part_csv_path = (
    "/workspace/ingestion/ingest_part_csv.py"
)

### Path transform bảng part từ Bronze sang Silver
silver_part_path = (
    "/workspace/transform/tmp_silver_part.py"
)

### Cấu hình SparkSubmitOperator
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

### Hàm tạo DbtTaskGroup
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

### Cấu hình DAG
with DAG(
    dag_id="dag_part",
    catchup=False,
    max_active_runs=1,
    default_args={
            "owner": "admin",
            "retries": 3,
            "retry_delay": timedelta(minutes=2),
            "retry_exponential_backoff": True,
            "max_retry_delay": timedelta(minutes=10),
            "execution_timeout": timedelta(minutes=20),
            "on_failure_callback": slack_notification_on_failure
        },
    on_success_callback=slack_notification_on_success,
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
        
        # Ingest Bảng Part từ Oracle sang Bronze
        bronze_part_ingest = BashOperator(
            task_id="bronze_part_ingest",
            bash_command=(
                f"python {ingest_part_csv_path} "
                "--ingest_date '{{ dag_run.conf[\"batch_date\"] }}'"
            ),
        )

        # Bảng Part sang Silver
        silver_part = SparkSubmitOperator(
            task_id="silver_part",
            application=silver_part_path,
            application_args=["--process_date", "{{ dag_run.conf['process_date'] }}"],
            **spark_submit_config,
        )

        # Bảng Part sang Gold stage
        gold_stag_part_tasks = create_dbt_group(
            group_id="gold_stag_part",
            select=["stg_part"],
        )

        # Bảng Part sang Gold snapshot
        gold_snap_part_tasks = create_dbt_group(
            group_id="gold_snap_part",
            select=["snap_part"],
        )

        # Bảng Part sang Gold dimension
        gold_dim_part_tasks = create_dbt_group(
            group_id="gold_dim_part",
            select=["dim_part"],
        )

        # Thứ tự task
        wait_for_part_csv_file_task >> bronze_part_ingest >> silver_part >> gold_stag_part_tasks >> gold_snap_part_tasks >> gold_dim_part_tasks
        

