
from datetime import datetime
from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.standard.operators.bash import BashOperator

process_path = "/workspace/ingestion/ingest_part_csv.py"

with DAG(
    dag_id="s3_key_sensor_example",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    wait_for_s3_file = S3KeySensor(
        task_id="wait_for_s3_file",
        aws_conn_id="aws_default",
        bucket_name="landing",
        bucket_key="part/*.csv",
        poke_interval=10,
        timeout=3600,
        wildcard_match=True,
        mode="reschedule"
    )

    iceberg_task = BashOperator(
        task_id="iceberg_task",
        bash_command=(
            f"python {process_path} "
            "--ingest_date '{{ ds }}'"
        )
    )

    wait_for_s3_file >> iceberg_task
