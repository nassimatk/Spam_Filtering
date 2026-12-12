"""DAG quotidien : controle de qualite des donnees."""

from datetime import datetime

from airflow import DAG

from common import DEFAULT_ARGS, spark_task


with DAG(
    dag_id="data_quality_daily",
    description="Verification de la qualite des donnees Spam Filtering",
    start_date=datetime(2026, 12, 1),
    schedule="0 4 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["spam-filtering", "e4", "quality"],
) as dag:

    quality_checks = spark_task(
        task_id="quality_checks",
        job="quality_checks",
        arguments=[
            "--date", "{{ ds }}",
            "--export",
        ],
    )
