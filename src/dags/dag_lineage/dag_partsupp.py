from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ExecutionConfig, ProfileConfig, RenderConfig
from cosmos.constants import ExecutionMode, TestBehavior
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from utils.alert_slack import slack_notification_on_failure, slack_notification_on_success

### Path ingest bảng partsupp từ Oracle sáng Bronze
ingest_partsupp_tbl_path = (
    "/workspace/ingestion/ingest_customer_partsupp_tbl.py"
)

### Path transform bảng partsup từ Bronze sang Silver
silver_partsupp_tbl_path = (
    "/workspace/transform/tmp_silver_partsupp.py"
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

###Tạo hàm DbtGroupTask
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

###Cấu hình DAG
with DAG(
    dag_id="dag_partsupp",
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

        # Ingest Bảng Partsupp từ Oracle sang Bronze
        bronze_partsupp_ingest = BashOperator(
            task_id="bronze_partsupp_ingest",
            bash_command=(
                f"python {ingest_partsupp_tbl_path} "
                "--table partsupp "
                "--ingest_date '{{ dag_run.conf[\"batch_date\"] }}'"
            ),
        )

        ### Tạo ExternalTaskSensor để chờ đợi task silver trong dag_supplier và dag_part hoàn thành trước khi tiếp tục
        wait_for_silver_supp_task = ExternalTaskSensor(
            task_id="wait_for_silver_supp_task",
            external_dag_id="dag_supplier",
            external_task_id="silver_supplier",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=60,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        wait_for_silver_part_task = ExternalTaskSensor(
            task_id="wait_for_silver_part_task",
            external_dag_id="dag_part",
            external_task_id="silver_part",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=60,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Partsupp sang Silver
        silver_partsupp = SparkSubmitOperator(
            task_id="silver_partsupp",
            application=silver_partsupp_tbl_path,
            application_args=["--process_date", "{{ dag_run.conf['process_date'] }}"],
            **spark_submit_config,
        )

        # Bảng Partsupp lên Staging
        stg_partsupp_tasks = create_dbt_group(
            group_id="stg_partsupp",
            select=["stg_partsupp"],
        )

        # Thứ tự task
        [bronze_partsupp_ingest, wait_for_silver_supp_task, wait_for_silver_part_task ] >> silver_partsupp >> stg_partsupp_tasks
        

