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
    dag_id="shopify_ingestion",
    description="Extract Shopify entities and upload landing files to S3",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retail", "shopify", "ingestion"],
) as dag:

    extract_customers = BashOperator(
        task_id="extract_customers",
        bash_command=(
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/extract_shopify_customers.py"
),
    )

    extract_inventory = BashOperator(
        task_id="extract_inventory",
       bash_command=(
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/extract_shopify_inventory.py"
),
    )

    extract_orders = BashOperator(
        task_id="extract_orders",
       bash_command=(
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/extract_shopify_orders.py"
),
    )

    extract_products = BashOperator(
        task_id="extract_products",
       bash_command=(
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/extract_shopify_products.py"
),
    )

    upload_to_s3 = BashOperator(
        task_id="upload_to_s3",
        bash_command=(
    "export PYTHONPATH=/opt/retail_project:$PYTHONPATH && "
    "cd /opt/retail_project && "
    "python scripts/upload_shopify_to_s3.py"
),
    )

    [
        extract_customers,
        extract_inventory,
        extract_orders,
        extract_products,
    ] >> upload_to_s3
