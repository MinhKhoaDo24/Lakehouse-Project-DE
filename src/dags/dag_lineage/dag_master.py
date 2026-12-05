from datetime import timedelta
from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)

LINEAGE_DAG_IDS = [
    "dag_nation_region",
    "dag_customer",
    "dag_supplier",
    "dag_part",
    "dag_partsupp",
    "dag_orders",
    "dag_lineitem",
]

with DAG(
    dag_id="dag_master",
    catchup=False,
    schedule=None,
    params={
        "batch_date": "1995-01-01",
        "process_date": "1995-01-01",
    },
    max_active_runs=1,
    max_active_tasks=7,
    default_args={
        "owner": "admin",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["master", "lakehouse"],
) as dag:

    trigger_tasks = []

    for lineage_dag_id in LINEAGE_DAG_IDS:

        trigger_task = TriggerDagRunOperator(
            task_id=f"trigger_{lineage_dag_id}",

            # DAG cần kích hoạt
            trigger_dag_id=lineage_dag_id,

            # Đồng bộ logical date giữa các DAG
            logical_date="{{ logical_date }}",

            # Truyền batch_date sang DAG con
            conf={
                "batch_date": "{{ params.batch_date }}"
            },

            # Chờ DAG con hoàn thành
            wait_for_completion=True,

            # Kiểm tra trạng thái mỗi 30 giây
            poke_interval=30,

            # Điều kiện thành công / thất bại
            allowed_states=["success"],
            failed_states=["failed"],

            # Không chiếm worker khi chờ
            deferrable=True,
        )

        trigger_tasks.append(trigger_task)

