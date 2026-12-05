from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ExecutionConfig, ProfileConfig, RenderConfig
from cosmos.constants import ExecutionMode, TestBehavior


ingest_bronze_nation_region_tbl_path = (
    "/workspace/ingestion/ingest_nation_region_tbl.py"
)

silver_nation_tbl_path = (
    "/workspace/transform/tmp_silver_nation.py"
)

silver_region_tbl_path = (
    "/workspace/transform/tmp_silver_region.py"
)

spark_submit_config = {
    "conn_id": "spark_default",
    "properties_file": "/workspace/spark/conf/spark-defaults.conf",
    "deploy_mode": "client",
    "driver_memory": "512m",
    "executor_cores": 1,
    "executor_memory": "1g",
    "total_executor_cores": 1,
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
    dag_id="dag_nation_region",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
    params={"batch_date": "1995-01-01",
            "process_date": "1995-01-01"},
    max_active_runs=1,
) as dag:

# Ingest Bảng Nation và Region từ Oracle sang Bronze
    nation_region_ingest = BashOperator(
        task_id="nation_region_ingest",
        bash_command=(
            f"python {ingest_bronze_nation_region_tbl_path} "
            "--table all"
        ),
    )

    silver_region = SparkSubmitOperator(
        task_id="silver_region",
        application=silver_region_tbl_path,
        application_args=["--process_date", "{{ params.process_date }}"],
        **spark_submit_config,
    )

    # Bảng Nation
    silver_nation = SparkSubmitOperator(
        task_id="silver_nation",
        application=silver_nation_tbl_path,
        application_args=["--process_date", "{{ params.process_date }}"],
        **spark_submit_config,
    )
    
    stg_nation_region_tasks = create_dbt_group(
        group_id="stg_nation_region",
        select=["stg_nation", "stg_region"],
    )

    nation_region_ingest >> silver_region >> silver_nation >>  stg_nation_region_tasks