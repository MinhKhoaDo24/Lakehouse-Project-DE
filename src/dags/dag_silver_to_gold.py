from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from cosmos import DbtTaskGroup, ProjectConfig, ExecutionConfig, ProfileConfig, RenderConfig
from cosmos.constants import ExecutionMode, TestBehavior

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
    dag_id="dag_silver_to_gold",
    schedule=None,
    catchup=False,
    params={"batch_date": "1995-01-01"},
    max_active_runs=1,
    default_args={
        "owner": "admin",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
) as dag:

    staging_tasks = create_dbt_group(
        group_id="staging",
        select=[
            "stg_customer",
            "stg_date",
            "stg_orders",
            "stg_part",
            "stg_supplier",
            "stg_lineitem",
        ],
    )

    snapshot_tasks = create_dbt_group(
        group_id="snapshots",
        select=["resource_type:snapshot"],
    )

    dimension_tasks = create_dbt_group(
        group_id="dimensions",
        select=[
            "dim_customer",
            "dim_date",
            "dim_orders",
            "dim_part",
            "dim_supplier",
        ],
    )

    intermediate_tasks = create_dbt_group(
        group_id="intermediate",
        select=["int_lineitem_enriched"],
    )

    fact_tasks = create_dbt_group(
        group_id="fact",
        select=["fact_lineitem"],
    )

    staging_tasks >> snapshot_tasks >> dimension_tasks >> intermediate_tasks >> fact_tasks