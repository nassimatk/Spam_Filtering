from datetime import datetime

from airflow.providers.docker.operators.docker import DockerOperator

from airflow import DAG

with DAG(
    dag_id="test_docker_e4",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["spam-filtering", "e4", "docker"],
) as dag:

    test_docker = DockerOperator(
        task_id="test_docker_connection",
        image="il15-spam-airflow:2.10.5",
        command=[
            "bash",
            "-c",
            "echo 'DockerOperator fonctionne avec succes !'"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="il15-spam_default",
        auto_remove="success",
        mount_tmp_dir=False,
        force_pull=False,
    )
