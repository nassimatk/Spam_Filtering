"""Test Airflow -> DockerOperator -> Spark Master/Worker."""

from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="test_spark_e4",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spam-filtering", "e4", "spark-test"],
) as dag:

    test_spark = DockerOperator(
        task_id="test_spark",
        image="spam-filtering-spark:3.4.1",
        entrypoint="/opt/spark/bin/spark-submit",
        command=[
            "--master", "spark://spark-master:7077",
            "--deploy-mode", "client",
            "--conf", "spark.driver.host=airflow-spark-pi",
            "--conf", "spark.driver.bindAddress=0.0.0.0",
            "--conf", "spark.cores.max=1",
            "--conf", "spark.executor.memory=512m",
            "--conf", "spark.driver.memory=512m",
            "/opt/spark/examples/src/main/python/pi.py",
            "2",
        ],
        container_name="airflow-spark-pi",
        docker_url="unix://var/run/docker.sock",
        network_mode="il15-spam_default",
        auto_remove="success",
        mount_tmp_dir=False,
        force_pull=False,
    )
