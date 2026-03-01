from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime
from random import randint

def choose_path():
    return "path_a" if randint(0, 1) == 0 else "path_b"

with DAG(
    dag_id="random_branch_dag",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    start = DummyOperator(task_id="start")

    branch = BranchPythonOperator(
        task_id="branch",
        python_callable=choose_path
    )

    path_a = DummyOperator(task_id="path_a")
    path_b = DummyOperator(task_id="path_b")

    end = DummyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    start >> branch >> [path_a, path_b] >> end
