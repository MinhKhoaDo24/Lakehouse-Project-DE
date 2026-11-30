from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="dag_bronze_to_silver",
    ###start_date=datetime(2023, 1, 1),
    ###schedule="@daily",
    catchup=False,
) as dag:
    
    def load_bronze_to_silver():
        # Logic to load data from bronze to silver layer
        print("Loading data from bronze to silver layer...")