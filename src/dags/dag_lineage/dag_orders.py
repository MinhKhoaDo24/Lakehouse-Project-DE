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

### Path ingest bảng orders từ Oracle sang Bronze
ingest_orders_path = (
    "/workspace/ingestion/ingest_orders_lineitem_tbl.py"
)

### Path transform bảng orders từ Bronze sang Silver
silver_orders_path = (
    "/workspace/transform/tmp_silver_orders.py"
)

### Câu hình SparkSubmitOperator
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
    dag_id="dag_orders",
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
        
        # Ingest Bảng Orders từ Oracle sang Bronze
        bronze_orders_ingest = BashOperator(
            task_id="orders_ingest",
            bash_command=(
                f"python {ingest_orders_path} "
                "--batch_date '{{ dag_run.conf[\"batch_date\"] }}' --table orders "
            ),
        )

        ### Tạo ExternalTaskSensor để chờ đợi task silver trong dag_customer hoàn thành trước khi tiếp tục
        wait_for_customer_silver_task = ExternalTaskSensor(
            task_id="wait_for_customer_silver_task",
            external_dag_id="dag_customer",
            external_task_id="silver_customer",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=60,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Orders sang Silver
        silver_orders = SparkSubmitOperator(
            task_id="silver_orders",
            application=silver_orders_path,
            application_args=["--process_date", "{{ dag_run.conf['process_date'] }}"],
            **spark_submit_config,
        )

        # Bảng Orders sang Gold stage
        gold_stag_orders_tasks = create_dbt_group(
            group_id="gold_stag_orders",
            select=["stg_orders"],
        )
        # Bảng Orders sang Gold dimension
        gold_dim_orders_tasks = create_dbt_group(
            group_id="gold_dim_orders",
            select=["dim_orders"],
        )

        # Thứ tự task
        [bronze_orders_ingest,wait_for_customer_silver_task] >> silver_orders >> gold_stag_orders_tasks >> gold_dim_orders_tasks


