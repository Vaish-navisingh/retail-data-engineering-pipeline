from datetime import datetime, timedelta
import http.client
import json
import socket
from urllib.parse import quote

from airflow import DAG
from airflow.operators.python import PythonOperator


class DockerSocketConnection(http.client.HTTPConnection):
    def __init__(self, socket_path):
        super().__init__("localhost", timeout=10)
        self.socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect(self.socket_path)


def check_kafka_streams():
    containers = [
        "retail-kafka",
        "retail-kafka-inventory-stream",
    ]

    for name in containers:
        conn = DockerSocketConnection("/var/run/docker.sock")
        conn.request("GET", f"/containers/{quote(name, safe='')}/json")
        response = conn.getresponse()

        if response.status != 200:
            message = response.read().decode()
            conn.close()
            raise RuntimeError(f"Cannot inspect {name}: {message}")

        details = json.loads(response.read())
        conn.close()

        if not details.get("State", {}).get("Running", False):
            raise RuntimeError(f"{name} is NOT running")

        print(f"{name}: RUNNING")

    print("Kafka broker and Retail streaming container are running.")


with DAG(
    dag_id="kafka_stream_ingestion",
    description="Monitor existing continuous Kafka Bronze stream",
    start_date=datetime(2026, 12, 18),
    schedule="*/5 * * * *",
    catchup=False,
    default_args={
        "owner": "retail-data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["retail", "kafka", "streaming", "bronze"],
) as dag:

    monitor_kafka_stream = PythonOperator(
        task_id="monitor_existing_kafka_stream",
        python_callable=check_kafka_streams,
    )
