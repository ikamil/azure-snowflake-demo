"""
DAG: Email-Triggered Data Pipeline

Demonstrates:
- Externally triggered DAG (no schedule, triggered by Lambda/Cloud Function)
- DAG run configuration parsing (file URLs from email processor)
- Cloud storage file reading from trigger payload
- Processing email attachments as data sources

Pattern: Email → Lambda → Trigger DAG → Read attachment → Process → Load
"""
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

from common.defaults import Team, default_dag_args, on_dag_failure_callback

DAG_ID = "email_attachment_processor"

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule=None,  # Externally triggered only
    start_date=datetime(2023, 1, 1),
    catchup=False,
    on_failure_callback=on_dag_failure_callback,
    tags=["email", "triggered", "attachments"],
    params={
        "attachment_s3_url": "",
        "sender_email": "",
        "subject": "",
    },
) as dag:

    start = EmptyOperator(task_id="start")

    @task(task_id="parse_trigger_config")
    def parse_config(**context) -> dict:
        """
        Parse the DAG run configuration to extract file location.
        The trigger (Lambda/Cloud Function) passes the S3 URL
        of the saved email attachment.
        """
        dag_run = context["dag_run"]
        conf = dag_run.conf or {}

        attachment_url = conf.get("attachment_s3_url", "")
        sender = conf.get("sender_email", "")
        subject = conf.get("subject", "")

        if not attachment_url:
            raise ValueError("No attachment URL provided in DAG trigger config")

        return {
            "file_url": attachment_url,
            "sender": sender,
            "subject": subject,
        }

    @task(task_id="download_and_process")
    def process_attachment(config: dict, **context):
        """
        Download the email attachment from cloud storage and process it.
        Supports CSV, Excel, and PDF attachments.
        """
        file_url = config["file_url"]

        # Determine file type and process accordingly
        if file_url.endswith(".csv"):
            # Process CSV attachment
            pass
        elif file_url.endswith((".xlsx", ".xls")):
            # Process Excel attachment
            pass
        elif file_url.endswith(".pdf"):
            # Extract tables from PDF using tabula-py
            pass

        return {"processed": True, "source": file_url}

    @task(task_id="load_processed_data")
    def load_data(result: dict, **context):
        """Load processed data to staging area in warehouse."""
        pass

    end = EmptyOperator(task_id="end")

    config = parse_config()
    processed = process_attachment(config)
    start >> config
    load_data(processed) >> end
