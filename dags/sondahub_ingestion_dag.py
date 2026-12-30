from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/opt/retail_project"

default_args = {
    "owner": "retail-data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="sondahub_ingestion",
    description="Extract SondaHub inventory and upload it to S3 landing",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retail", "sondahub", "ingestion"],
) as dag:

    extract_inventory = BashOperator(
        task_id="extract_inventory",
        bash_command=(
           
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/extract_sondahub_file_drops.py"

        ),
    )
