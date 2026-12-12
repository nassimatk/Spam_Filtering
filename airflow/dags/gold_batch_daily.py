"""DAG quotidien : Bronze -> Silver -> Gold -> PostgreSQL."""

from datetime import datetime

from airflow import DAG

from common import DEFAULT_ARGS, spark_task


with DAG(
    dag_id="gold_batch_daily",
    description="Pipeline quotidien du projet Spam Filtering",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["spam-filtering", "e4", "gold"],
) as dag:

    bronze_to_silver = spark_task(
        task_id="bronze_to_silver",
        job="bronze_to_silver",
        arguments=["--date", "{{ ds }}"],
    )

    build_gold = spark_task(
        task_id="build_gold",
        job="build_gold",
        arguments=[
            "--date", "{{ ds }}",
            "--export",
        ],
    )

    bronze_to_silver >> build_gold
