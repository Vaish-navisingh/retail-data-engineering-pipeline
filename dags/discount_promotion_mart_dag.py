from datetime import datetime
import boto3
import http.client
import json
import socket
import uuid

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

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
        raise RuntimeError("AWS credentials are unavailable in Airflow.")

    frozen = credentials.get_frozen_credentials()

    if not frozen.access_key or not frozen.secret_key:
        raise RuntimeError("AWS access credentials are incomplete.")

    env = [
        f"AWS_ACCESS_KEY_ID={frozen.access_key}",
        f"AWS_SECRET_ACCESS_KEY={frozen.secret_key}",
        f"AWS_REGION={AWS_REGION}",
        f"AWS_DEFAULT_REGION={AWS_REGION}",
    ]

    if frozen.token:
        env.append(f"AWS_SESSION_TOKEN={frozen.token}")

    return env


def run_discount_promotion_mart():

    stage = "discount-promotion-mart"
    container_name = f"retail-{stage}-{uuid.uuid4().hex[:10]}"
    container_id = None

    config = {
        "Image": SPARK_IMAGE,
        "Cmd": [
    		"spark-submit",
   		 "/app/src/transformations/gold/build_discount_promotion_mart.py"
		],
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
                f"Container creation failed: "
                f"{response.decode('utf-8', errors='replace')}"
            )

        container_id = json.loads(response)["Id"]

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/start"
        )

        if status not in (204, 304):
            raise RuntimeError(
                f"Container start failed: "
                f"{response.decode('utf-8', errors='replace')}"
            )

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/wait?condition=not-running",
            timeout=7200
        )

        if status != 200:
            raise RuntimeError("Spark container wait failed.")

        exit_code = json.loads(response).get("StatusCode")

        status, logs = docker_request(
            "GET",
            f"/containers/{container_id}/logs?stdout=1&stderr=1"
        )

        if status != 200:
            raise RuntimeError("Spark log retrieval failed.")

        print("========== DISCOUNT PROMOTION MART LOGS ==========")
        print(logs.decode("utf-8", errors="replace"))
        print("==================================================")

        if exit_code != 0:
            raise RuntimeError(
                f"Discount Promotion Mart failed. Exit code: {exit_code}"
            )

        print("Discount & Promotion Mart completed successfully.")

    finally:
        if container_id:
            docker_request(
                "DELETE",
                f"/containers/{container_id}?force=true"
            )


with DAG(
    dag_id="discount_promotion_mart",
    description="Build Shopify Discount and Promotion Gold Iceberg Mart",
    start_date=datetime(2026, 12, 29),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["retail", "gold", "discount", "promotion", "iceberg", "s3"]
) as dag:

    build_discount_promotion_mart = PythonOperator(
        task_id="build_discount_promotion_mart",
        python_callable=run_discount_promotion_mart
    )
