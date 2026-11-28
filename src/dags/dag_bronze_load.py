from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BashOperator
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="dag_bronze_load",
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    def load_bronze_data():
        # Logic to load data into the bronze layer
        print("Loading data into the bronze layer...")

    load_bronze_task = PythonOperator(
        task_id="load_bronze_data",
        python_callable=load_bronze_data,
    )

    run_bash_command = BashOperator(
        task_id="run_bash_command",
        bash_command="echo 'Running a bash command...'",
    )

    load_bronze_task >> run_bash_command