
from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

with DAG(
    dag_id="dag_b",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:

    run_task_b = PythonOperator(
        task_id="run_task_b",
        python_callable=lambda: print("DAG B completed!"),
    )

    run_task_b
