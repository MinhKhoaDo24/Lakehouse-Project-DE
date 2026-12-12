from datetime import timedelta, datetime
from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)
from utils.alert_slack import slack_notification_on_success, slack_notification_on_trigger_failure

##############################
today = datetime.now()
start_date = datetime.strptime("1995-02-08", "%Y-%m-%d")

delta = today - start_date
###############################

### Thống kê DAG con cần kích hoạt theo thứ tự
LINEAGE_DAG_IDS = [
    "dag_nation_region",
    "dag_customer",
    "dag_supplier",
    "dag_part",
    "dag_partsupp",
    "dag_orders",
    "dag_lineitem",
]

### Cấu hình DAG chính để kích hoạt các DAG con theo thứ tự
with DAG(
    dag_id="dag_master",
    catchup=False,
    schedule="@daily", 
    params={
        "batch_date": f"{{{{ macros.ds_add(ds, -{delta.days}) }}}}",
        "process_date": f"{{{{ macros.ds_add(ds, -{delta.days}) }}}}",
    },
    max_active_runs=1,
    max_active_tasks=7,
    default_args={
        "owner": "admin",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    on_success_callback=slack_notification_on_success,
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
                "batch_date": f"{{{{ macros.ds_add(ds, -{delta.days}) }}}}",
                "process_date": f"{{{{ macros.ds_add(ds, -{delta.days}) }}}}",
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

            # Retry khi không trigger được DAG con
            retries=3,
            retry_delay=timedelta(minutes=1),

            # Slack alert khi trigger task thất bại
            on_failure_callback=slack_notification_on_trigger_failure,
        )

        trigger_tasks.append(trigger_task)

