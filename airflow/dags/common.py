"""Configuration commune aux DAG Airflow du projet Spam Filtering."""

from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator

SPARK_IMAGE = "spam-filtering-spark:3.4.1"
SPARK_MASTER = "spark://spark-master:7077"
DOCKER_NETWORK = "il15-spam_default"

DEFAULT_ARGS = {
    "owner": "Safa Belhoufrte",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def spark_task(task_id, job, arguments=None):
    """Crée une tâche Airflow exécutant un job Spark dans Docker."""

    arguments = arguments or []

    command = [
        "/opt/spark/bin/spark-submit",
        "--master", SPARK_MASTER,
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.cores.max=1",
        "--conf", "spark.executor.memory=512m",
        "--conf", "spark.driver.memory=512m",
        f"/opt/app/jobs/{job}.py",
        *arguments,
    ]

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        auto_remove="success",
        mount_tmp_dir=False,
        environment={
            "PYTHONPATH": "/opt/app",
        },
    )
