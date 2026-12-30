
from datetime import datetime
import boto3
import http.client
import json
import socket
import uuid

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)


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
            headers=headers,
        )

        response = conn.getresponse()
        return response.status, response.read()

    finally:
        conn.close()


def get_aws_environment():
    session = boto3.Session(region_name=AWS_REGION)
    credentials = session.get_credentials()

    if credentials is None:
        raise RuntimeError("AWS credentials unavailable in Airflow.")

    frozen = credentials.get_frozen_credentials()

    if not frozen.access_key or not frozen.secret_key:
        raise RuntimeError("AWS credentials are incomplete.")

    env = [
        f"AWS_ACCESS_KEY_ID={frozen.access_key}",
        f"AWS_SECRET_ACCESS_KEY={frozen.secret_key}",
        f"AWS_REGION={AWS_REGION}",
        f"AWS_DEFAULT_REGION={AWS_REGION}",
    ]

    if frozen.token:
        env.append(f"AWS_SESSION_TOKEN={frozen.token}")

    return env


def run_verification():
    stage = "iceberg-verification"
    container_name = f"retail-{stage}-{uuid.uuid4().hex[:10]}"
    container_id = None

    config = {
        "Image": SPARK_IMAGE,
        "Cmd": ["spark-submit", "/app/src/transformations/verify_iceberg_tables.py"],
        "WorkingDir": "/opt/spark/work-dir",
        "Env": get_aws_environment(),
        "Tty": True,
        "AttachStdout": True,
        "AttachStderr": True,
        "HostConfig": {
            "Binds": [PROJECT_BIND],
            "NetworkMode": DOCKER_NETWORK,
        },
    }

    try:
        status, response = docker_request(
            "POST",
            f"/containers/create?name={container_name}",
            config,
        )

        if status not in (200, 201):
            raise RuntimeError(
                "Verification container creation failed: "
                + response.decode("utf-8", errors="replace")
            )

        container_id = json.loads(response)["Id"]

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/start",
        )

        if status not in (204, 304):
            raise RuntimeError(
                "Verification container start failed: "
                + response.decode("utf-8", errors="replace")
            )

        status, response = docker_request(
            "POST",
            f"/containers/{container_id}/wait?condition=not-running",
            timeout=7200,
        )

        if status != 200:
            raise RuntimeError("Verification container wait failed.")

        exit_code = json.loads(response).get("StatusCode")

        status, logs = docker_request(
            "GET",
            f"/containers/{container_id}/logs?stdout=1&stderr=1",
        )

        if status != 200:
            raise RuntimeError("Verification log retrieval failed.")

        print(logs.decode("utf-8", errors="replace"))

        if exit_code != 0:
            raise RuntimeError(
                f"Iceberg verification failed. Exit code: {exit_code}"
            )

        print("All existing Iceberg tables verified successfully.")

    finally:
        if container_id:
            docker_request(
                "DELETE",
                f"/containers/{container_id}?force=true",
            )


def choose_execution_mode(**context):
    mode = context["params"]["execution_mode"]

    if mode == "full":
        return [
            "trigger_sondahub_ingestion",
            "trigger_shopify_ingestion",
            "trigger_kafka_stream_ingestion",
        ]

    return "verify_existing_iceberg_tables"


with DAG(
    dag_id="retail_master_pipeline",
    description="Retail pipeline with read-only verification and full execution modes",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "retail-data-engineering",
    },
    params={
        "execution_mode": Param(
            "verify",
            type="string",
            enum=["verify", "full"],
            description="verify = read-only Iceberg verification; full = run ingestion and transformations",
        )
    },
    tags=["retail", "master", "end-to-end"],
) as dag:

    select_execution_mode = BranchPythonOperator(
        task_id="select_execution_mode",
        python_callable=choose_execution_mode,
    )

    verify_existing_iceberg_tables = PythonOperator(
        task_id="verify_existing_iceberg_tables",
        python_callable=run_verification,
    )

    sondahub_ingestion = TriggerDagRunOperator(
        task_id="trigger_sondahub_ingestion",
        trigger_dag_id="sondahub_ingestion",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    shopify_ingestion = TriggerDagRunOperator(
        task_id="trigger_shopify_ingestion",
        trigger_dag_id="shopify_ingestion",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    kafka_stream_ingestion = TriggerDagRunOperator(
        task_id="trigger_kafka_stream_ingestion",
        trigger_dag_id="kafka_stream_ingestion",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    bronze_transformation = TriggerDagRunOperator(
        task_id="trigger_bronze_transformation",
        trigger_dag_id="bronze_transformation",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    silver_transformation = TriggerDagRunOperator(
        task_id="trigger_silver_transformation",
        trigger_dag_id="silver_transformation",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    gold_transformation = TriggerDagRunOperator(
        task_id="trigger_gold_transformation",
        trigger_dag_id="gold_transformation",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    pipeline_complete = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule="none_failed_min_one_success",
    )

    select_execution_mode >> verify_existing_iceberg_tables

    select_execution_mode >> [
        sondahub_ingestion,
        shopify_ingestion,
        kafka_stream_ingestion,
    ]

    [
        sondahub_ingestion,
        shopify_ingestion,
        kafka_stream_ingestion,
    ] >> bronze_transformation

    bronze_transformation >> silver_transformation >> gold_transformation

    [
        verify_existing_iceberg_tables,
        gold_transformation,
    ] >> pipeline_complete
