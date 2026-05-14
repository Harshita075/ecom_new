import json
import logging
import os
from datetime import datetime
from urllib import request
from urllib.error import URLError

from airflow import DAG
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime


def send_teams_alert(context):
    """Send a task failure alert to Microsoft Teams."""
    webhook_url = os.getenv("TEAMS_WEBHOOK_URL")
    if not webhook_url:
        logging.warning("TEAMS_WEBHOOK_URL is not configured; skipping Teams alert.")
        return

    task_instance = context["task_instance"]
    dag_id = task_instance.dag_id
    task_id = task_instance.task_id
    run_id = context.get("run_id", "manual")
    exception = context.get("exception")
    log_url = task_instance.log_url

    message = (
        f"Airflow task failed\n\n"
        f"**DAG:** {dag_id}\n\n"
        f"**Task:** {task_id}\n\n"
        f"**Run:** {run_id}\n\n"
        f"**Error:** {exception}\n\n"
        f"[View logs]({log_url})"
    )

    payload = json.dumps({"text": message}).encode("utf-8")
    req = request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with request.urlopen(req, timeout=10) as response:
            logging.info("Teams alert sent. Status code: %s", response.status)
    except URLError as exc:
        logging.exception("Failed to send Teams alert: %s", exc)


with DAG(
    dag_id="test_connections",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["testing"],
    default_args={
        "on_failure_callback": send_teams_alert,
    },
) as dag:
    
    # Task 1: Test S3
    # Replace 'your-test-bucket-name' with an actual bucket name you have access to
    test_s3 = S3ListOperator(
        task_id="test_s3_connection",
        aws_conn_id="s3_default",
        bucket="luminates-project" 
    )

    # Task 2: Test Snowflake
    test_snowflake = SQLExecuteQueryOperator(
        task_id="test_snowflake_connection",
        conn_id="snowflake_default",
        sql="SELECT CURRENT_VERSION();"
    )
