from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import subprocess

def run_kafka_producer():
    subprocess.run(["python", "/opt/airflow/scripts/produce_data.py"], check=True)

default_args = {'start_date': datetime(2025, 8, 4)}

with DAG("real_time_taxi_pipeline_2", default_args=default_args, schedule_interval=None, catchup=False) as dag:

    start_producer = PythonOperator(
        task_id="start_kafka_producer",
        python_callable=run_kafka_producer
    )

    flink_job = BashOperator(
        task_id="submit_flink_job",
        bash_command="python /opt/airflow/scripts/demand_aggregator.py"
    )

    start_producer >> flink_job
