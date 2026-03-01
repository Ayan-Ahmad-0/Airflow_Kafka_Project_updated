from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'start_date': datetime(2025, 8, 1),
}

with DAG(
    'flink_taxi_pipeline',
    default_args=default_args,
    schedule_interval='*/5 * * * *',
    catchup=False
) as dag:

    run_flink_job = BashOperator(
        task_id='run_flink_job',
        bash_command='/home/airflow/.local/lib/python3.7/site-packages/pyflink/bin/flink run -py /opt/airflow/scripts/flink_aggregator.py',
        env={
            'PATH': '/home/airflow/.local/lib/python3.7/site-packages/pyflink/bin:/usr/local/bin:/usr/bin:/bin',
            'FLINK_HOME': '/opt/flink'
        }
    )
    check_postgres_data = PostgresOperator(
        task_id='check_demand_output_data',
        postgres_conn_id='phost',  # This must match your Airflow connection ID
        sql="""
            SELECT COUNT(*) FROM demand_output;
        """
    )

    run_flink_job >> check_postgres_data