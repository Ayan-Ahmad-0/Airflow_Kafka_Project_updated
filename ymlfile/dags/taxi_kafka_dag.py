from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 8, 10),
    "retries": 0
}

with DAG(
    "kafka_taxi",
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:

    run_pipeline = BashOperator(
        task_id="run_kafka_pipeline",
        bash_command="python /opt/airflow/scripts/kafka_taxi_pipeline.py"

    )

    run_pipeline
