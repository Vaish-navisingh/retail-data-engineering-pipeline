
from datetime import datetime
import boto3
import http.client
import json
import socket
import uuid

from airflow import DAG
from airflow.operators.python import PythonOperator

AWS_REGION = "ap-southeast-2"
PROJECT_BIND = "D:\\retail-data-engineering-pipeline:/app"
DOCKER_NETWORK = "retail-pipeline-network"
SPARK_IMAGE = "retail-spark-iceberg:4.1.4"


class DockerSocketConnection(http.client.HTTPConnection):

    def __init__(self, timeout=7200):
        super().__init__("localhost", timeout=timeout)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect("/var/run/docker.sock")


def docker_request(method, path, body=None, timeout=7200):
    conn = DockerSocketConnection(timeout)

    try:
        headers = {}
        if body is not None:
            headers["Content-Type"] = "application/json"

        conn.request(
            method,
            path,
            body=json.dumps(body) if body is not None else None,
            headers=headers
        )

        response = conn.getresponse()
        return response.status, response.read()

    finally:
        conn.close()


def get_aws_environment():

    session = boto3.Session(region_name=AWS_REGION)
    credentials = session.get_credentials()

    if credentials is None:
        raise RuntimeError(
            "AWS credentials are unavailable in Airflow."
        )

    frozen = credentials.get_frozen_credentials()

    if not frozen.access_key or not frozen.secret_key:
        raise RuntimeError(
            "AWS access credentials are incomplete."
        )

    env = [
        f"AWS_ACCESS_KEY_ID={frozen.access_key}",
        f"AWS_SECRET_ACCESS_KEY={frozen.secret_key}",
        f"AWS_REGION={AWS_REGION}",
        f"AWS_DEFAULT_REGION={AWS_REGION}",
    ]

    if frozen.token:
        env.append(f"AWS_SESSION_TOKEN={frozen.token}")

    return env


def run_spark_job(stage, script, arguments=None):

    container_name = f"retail-{stage}-{uuid.uuid4().hex[:10]}"
    container_id = None

    command = [
    "spark-submit",
    "--driver-memory", "1g",
    script
]

    config = {
        "Image": SPARK_IMAGE,
        "Cmd": command,
        "WorkingDir": "/opt/spark/work-dir",
        "Env": get_aws_environment(),
        "Tty": True,
        "AttachStdout": True,
        "AttachStderr": True,
        "HostConfig": {
            "Binds": [PROJECT_BIND],
            "NetworkMode": DOCKER_NETWORK
        }
    }

    try:
        status, response = docker_request(
            "POST",
            f"/containers/create?name={container_name}",
            config
        )

        if status not in (200, 201):
            raise RuntimeError(
                f"{stage} container creation failed: "
                f"{response.decode('utf-8', errors='replace')}"
            )

        container_id = json.loads(response)["Id"]
        print(f"{stage} Spark container created.")

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/start"
        )

        if status not in (204, 304):
            raise RuntimeError(
                f"{stage} container start failed: "
                f"{response.decode('utf-8', errors='replace')}"
            )

        print(f"{stage} Spark job started.")

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/wait?condition=not-running",
            timeout=7200
        )

        if status != 200:
            raise RuntimeError(
                f"{stage} Spark wait failed: "
                f"{response.decode('utf-8', errors='replace')}"
            )

        exit_code = json.loads(response).get("StatusCode")

        status, logs = docker_request(
            "GET",
            f"/containers/{container_id}/logs?stdout=1&stderr=1"
        )

        if status != 200:
            raise RuntimeError(
                f"{stage} log retrieval failed: "
                f"{logs.decode('utf-8', errors='replace')}"
            )

        spark_output = logs.decode(
            "utf-8",
            errors="replace"
        )

        print(f"========== {stage.upper()} SPARK LOGS ==========")
        print(spark_output)
        print("===============================================")

        if exit_code != 0:
            raise RuntimeError(
                f"{stage} Spark job failed. "
                f"Exit code: {exit_code}\n"
                f"ACTUAL SPARK ERROR:\n"
                f"{spark_output[-12000:]}"
            )

        print(f"{stage} transformation completed successfully.")

       

    finally:
        if container_id:
            docker_request(
                "DELETE",
                f"/containers/{container_id}?force=true"
            )


def run_bronze_transformation():
    run_spark_job(
        "bronze",
        "/app/src/transformations/bronze/ingest_bronze.py",
        ["--write"]
    )


with DAG(
    dag_id="bronze_transformation",
    description="Run Bronze Iceberg transformation on AWS S3",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    tags=["retail", "bronze", "iceberg", "s3"]
) as dag:

    bronze_spark_job = PythonOperator(
        task_id="run_bronze_iceberg_write",
        python_callable=run_bronze_transformation
    )
