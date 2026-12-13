"""Configuration commune des DAG E4 - Spam Filtering."""

import os
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator

DEFAULT_ARGS = {
    "owner": "Safa Belhoufrte",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

SPARK_IMAGE = "spam-filtering-spark:3.4.1"
SPARK_MASTER = "spark://spark-master:7077"
DOCKER_NETWORK = "il15-spam_default"

def spark_task(task_id, job, arguments=None):
    """Execute un job Spark E3 dans un conteneur temporaire."""

    arguments = arguments or []

    driver_name = (
        "e4-{{ dag.dag_id | replace('_', '-') }}-"
        "{{ task.task_id | replace('_', '-') }}-"
        "{{ ts_nodash | lower }}-{{ ti.try_number }}"
    )

    command = [
        "--master", SPARK_MASTER,
        "--deploy-mode", "client",
        "--conf", f"spark.driver.host={driver_name}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.cores.max=1",
        "--conf", "spark.executor.memory=512m",
        "--conf", "spark.driver.memory=512m",
        "--conf", "spark.network.timeout=600s",
        "--conf", "spark.executor.heartbeatInterval=30s",
        "--conf", "spark.python.authenticate.socketTimeout=600",
        f"/opt/app/jobs/{job}.py",
        *arguments,
    ]

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        entrypoint="/opt/spark/bin/spark-submit",
        command=command,
        container_name=driver_name,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        auto_remove="force",
        mount_tmp_dir=False,
        force_pull=False,
        environment={
            "PYTHONPATH": "/opt/app",
            "S3_ENDPOINT": os.getenv(
                "S3_ENDPOINT", "http://minio:9000"
            ),
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB_WAREHOUSE": "warehouse",
        },
        private_environment={
            "S3_ACCESS_KEY": os.getenv("S3_ACCESS_KEY", ""),
            "S3_SECRET_KEY": os.getenv("S3_SECRET_KEY", ""),
            "POSTGRES_USER": os.getenv("POSTGRES_USER", ""),
            "POSTGRES_PASSWORD": os.getenv(
                "POSTGRES_PASSWORD", ""
            ),
        },
    )