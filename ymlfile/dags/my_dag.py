from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from random import randint
from datetime import datetime

def _training_model():
    return randint(1,10)

def _choose_best_model(**kwargs):
    ti = kwargs['ti']
    accuracies = ti.xcom_pull(task_ids=[
        'training_model_A',
        'training_model_B',
        'training_model_C'
    ])
    print(f"Model Accuracies: {accuracies}")
    best_accuracy = max(accuracies)
    print(f"Best Accuracy: {best_accuracy}")
    if best_accuracy < 8:
        return 'inaccurate'
    elif best_accuracy >= 8:
        return 'accurate'
with DAG("mydag", 
         start_date=datetime(2025, 1, 1),
         schedule_interval="@daily",
         catchup=False) as dag:
    
    training_model_A = PythonOperator(
        task_id="training_model_A",
        python_callable=_training_model,
        do_xcom_push=True
    )

    training_model_B = PythonOperator(
        task_id="training_model_B",
        python_callable=_training_model,
        do_xcom_push=True
    )

    training_model_C = PythonOperator(
        task_id="training_model_C",
        python_callable=_training_model,
        do_xcom_push=True
    )

    choose_best = BranchPythonOperator(
        task_id="choose_best",
        python_callable=_choose_best_model,
        provide_context=True  # needed to use kwargs
    )

    accurate = BashOperator(
        task_id="accurate",
        bash_command="echo 'accurate'"
    )

    inaccurate = BashOperator(
        task_id="inaccurate",
        bash_command="echo 'inaccurate'"
    )

    # Set task dependencies
    [training_model_A, training_model_B, training_model_C] >> choose_best
    choose_best >> [accurate, inaccurate]
