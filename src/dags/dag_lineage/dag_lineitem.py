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

### Path ingest bảng lineitem từ Oracle sang Bronze
ingest_lineitem_path = (
    "/workspace/ingestion/ingest_orders_lineitem_tbl.py"
)

### Path transform bảng lineitem từ Bronze sang Silver
silver_lineitem_path = (
    "/workspace/transform/tmp_silver_lineitem.py"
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

#### Hàm tạo DbtTaskGroup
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
    dag_id="dag_lineitem",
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
        
        # Ingest Bảng Lineitem từ Oracle sang Bronze
        bronze_lineitem_ingest = BashOperator(
            task_id="bronze_lineitem_ingest",
            bash_command=(
                f"python {ingest_lineitem_path} "
                "--batch_date '{{ dag_run.conf[\"batch_date\"] }}' --table lineitem "
            ),
        )

        ### Tạo ExternalTaskSensor để chờ đợi task silver trong dag_customer và dag_orders hoàn thành trước khi tiếp tục
        wait_for_customer_silver_task = ExternalTaskSensor(
            task_id="wait_for_customer_silver_task",
            external_dag_id="dag_customer",
            external_task_id="silver_customer",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        wait_for_orders_silver_task = ExternalTaskSensor(
            task_id="wait_for_orders_silver_task",
            external_dag_id="dag_orders",
            external_task_id="silver_orders",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        wait_for_partsupp_silver_task = ExternalTaskSensor(
            task_id="wait_for_partsupp_silver_task",
            external_dag_id="dag_partsupp",
            external_task_id="silver_partsupp",
            allowed_states=["success"], #Trạng thái của task bên ngoài mà sensor sẽ coi là thành công.
            failed_states=["failed", "upstream_failed"],
            mode="reschedule",
            poke_interval=30,   #Khoảng cách giữa hai lần sensor kiểm tra trạng thái task bên ngoài.
            timeout=3600,
        )

        # Bảng Lineitem sang Silver
        silver_lineitem = SparkSubmitOperator(
            task_id="silver_lineitem",
            application=silver_lineitem_path,
            application_args=["--process_date", "{{ dag_run.conf['process_date'] }}"],
            **spark_submit_config,
        )

        # Bảng Date sang Gold dimension
        gold_dim_date = create_dbt_group(
            group_id="gold_dim_date",
            select=["dim_date"],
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

        # Bảng Lineitem sang Gold fact
        gold_fact_lineitem_tasks = create_dbt_group(
            group_id="gold_fact_lineitem",
            select=["fact_lineitem"],
        )

        # Thứ tự task
        [bronze_lineitem_ingest, wait_for_customer_silver_task, wait_for_orders_silver_task, wait_for_partsupp_silver_task] >> silver_lineitem >> gold_stag_lineitem_tasks >> gold_dim_date
        gold_dim_date >>  gold_enrich_lineitem_tasks >> gold_fact_lineitem_tasks

