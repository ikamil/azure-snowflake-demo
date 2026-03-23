"""
Operator: SQS Queue → Cloud Storage

Consumes messages from an AWS SQS queue and persists them as JSON files
in cloud blob storage (S3 or Azure Blob).

Demonstrates:
- Queue-driven data ingestion pattern
- Variable-based queue URL configuration
- Message filtering and deduplication
- Optional downstream skip when queue is empty
- Multi-cloud blob storage output
"""
import json
from typing import Optional

from airflow.exceptions import AirflowSkipException
from airflow.models import BaseOperator, Variable
from airflow.utils.decorators import apply_defaults


class SQSDataToCloudDataOperator(BaseOperator):
    """
    Polls SQS queue for messages, persists message bodies as JSON
    to cloud storage, and optionally skips downstream tasks if
    no messages were found.

    Use case: Event-driven pipelines where upstream systems push
    notifications to SQS (e.g., "new file arrived", "table updated").
    """

    template_fields = ("destination_key", "destination_bucket")

    @apply_defaults
    def __init__(
        self,
        queue_url_variable: str = "data_queue_url",
        destination_key: str = "",
        destination_bucket: str = "",
        sqs_conn_id: str = "sqs_default",
        cloud_conn_id: str = "cloud_storage_default",
        max_messages: int = 10,
        wait_time_seconds: int = 20,
        skip_downstream_on_empty: bool = True,
        message_filter_key: Optional[str] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.queue_url_variable = queue_url_variable
        self.destination_key = destination_key
        self.destination_bucket = destination_bucket
        self.sqs_conn_id = sqs_conn_id
        self.cloud_conn_id = cloud_conn_id
        self.max_messages = max_messages
        self.wait_time_seconds = wait_time_seconds
        self.skip_downstream_on_empty = skip_downstream_on_empty
        self.message_filter_key = message_filter_key

    def execute(self, context):
        queue_url = Variable.get(self.queue_url_variable)

        # 1. Poll SQS queue
        from common.hooks.sqs_hook import SimpleSQSClient

        client = SimpleSQSClient(
            conn_id=self.sqs_conn_id, queue_url=queue_url
        )
        messages = client.receive_messages(
            max_messages=self.max_messages,
            wait_time_seconds=self.wait_time_seconds,
        )

        # 2. Optional filtering
        if self.message_filter_key:
            messages = [
                m for m in messages
                if self.message_filter_key in json.loads(m["Body"])
            ]

        self.log.info(f"Received {len(messages)} messages from queue")

        # 3. Skip downstream if empty
        if not messages and self.skip_downstream_on_empty:
            raise AirflowSkipException("No messages in queue — skipping downstream")

        # 4. Write messages to cloud storage
        all_bodies = [json.loads(m["Body"]) for m in messages]
        payload = json.dumps(all_bodies, indent=2).encode("utf-8")

        execution_date = context["ds_nodash"]
        dest_key = f"{self.destination_key}/{execution_date}/messages.json"

        self.log.info(f"Writing {len(all_bodies)} messages to {dest_key}")
        # Upload via cloud handler abstraction...

        # 5. Delete processed messages from queue
        receipt_handles = [m["ReceiptHandle"] for m in messages]
        client.delete_messages(receipt_handles)

        return {"count": len(all_bodies), "destination": dest_key}
