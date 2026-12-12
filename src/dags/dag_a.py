
from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

with DAG(
    dag_id="dag_a",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    run_task_a = PythonOperator(
        task_id="run_task_a",
        python_callable=lambda: print("DAG A completed!"),
    )

    trigger_b = TriggerDagRunOperator(
        task_id="trigger_dag_b",
        trigger_dag_id="dag_b",
        wait_for_completion=False,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    run_task_a >> trigger_b
