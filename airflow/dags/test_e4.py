from datetime import datetime

from airflow.operators.python import PythonOperator

from airflow import DAG


def start():
    print("Spam Filtering : demarrage du pipeline")


def process():
    print("Simulation du traitement Spark")


def finish():
    print("Pipeline termine avec succes")


with DAG(
    dag_id="test_e4",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["spam-filtering", "e4"],
) as dag:

    task_start = PythonOperator(
        task_id="start",
        python_callable=start,
    )

    task_process = PythonOperator(
        task_id="process",
        python_callable=process,
    )

    task_finish = PythonOperator(
        task_id="finish",
        python_callable=finish,
    )

    task_start >> task_process >> task_finish
