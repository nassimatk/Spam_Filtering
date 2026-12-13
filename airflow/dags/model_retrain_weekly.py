"""DAG E4 - Reentrainement hebdomadaire des modeles Spam Filtering."""

from datetime import datetime

from airflow import DAG
from common import DEFAULT_ARGS, spark_task

with DAG(
    dag_id="model_retrain_weekly",
    description="Entrainement NB/LR et promotion du meilleur modele",
    start_date=datetime(2026, 12, 1),
    schedule="0 3 * * 1",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["spam-filtering", "e4", "ml", "weekly"],
) as dag:

    train_naive_bayes = spark_task(
        task_id="train_naive_bayes",
        job="train_model",
        arguments=[
            "--algo", "nb",
            "--source", "silver",
            "--version", "{{ ds_nodash }}",
        ],
    )

    train_logistic_regression = spark_task(
        task_id="train_logistic_regression",
        job="train_model",
        arguments=[
            "--algo", "lr",
            "--source", "silver",
            "--version", "{{ ds_nodash }}",
        ],
    )

    promote_best_model = spark_task(
        task_id="promote_best_model",
        job="promote_model",
    )

    train_naive_bayes >> train_logistic_regression >> promote_best_model