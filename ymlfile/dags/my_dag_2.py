from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator  # ✅ Import this
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'coder2j',
    'retries': 5,
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    dag_id='dag_with_postgres_operator_v02',
    default_args=default_args,  # ✅ Fixed typo
    start_date=datetime(2021, 1, 1),
    schedule_interval='0 0 * * *',
    catchup=False
) as dag:

    task1 = PostgresOperator(
        task_id='create_postgres_table',
        postgres_conn_id='postgres_localhost',
        sql="""
            
           create table if not exists dag_runs (
                db date,
                dag_id character varying,
                primary key (db, dag_id)
           
           )
"""
    )
    task2 = PostgresOperator(
        task_id='Insert_into_table',
        postgres_conn_id='postgres_localhost',
        sql="""
          
             INSERT INTO dag_runs (db, dag_id)
        VALUES ('{{ ds }}', '{{ dag.dag_id }}')ON CONFLICT (db, dag_id) DO NOTHING;

"""
    )
    task1 >> task2
