"""
DBT Model Change Tracker — SQS and Azure Queue implementations.

Demonstrates:
- Strategy pattern for multi-cloud message queue integration
- SQS FIFO queue message publishing
- Azure Storage Queue message publishing
- No-op tracker for development/testing
- Factory function to select tracker based on cloud environment
"""
import json
import logging
from abc import ABC, abstractmethod
from typing import Optional

from airflow.models import Variable

from common.defaults import AIRFLOW_CLOUD
from common.constants import Cloud

log = logging.getLogger(__name__)


class BaseModelChangeTracker(ABC):
    """Interface for tracking dbt model changes via message queues."""

    @abstractmethod
    def capture_model_change(
        self, model_name: str, dag_id: str, execution_date: str
    ) -> None:
        """Publish a model-change event to the queue."""
        pass

    @abstractmethod
    def process_all_changed_models(self) -> list:
        """Consume all pending model-change messages from the queue."""
        pass


class NoOpModelChangeTracker(BaseModelChangeTracker):
    """No-op tracker for local dev or when tracking is disabled."""

    def capture_model_change(self, model_name, dag_id, execution_date):
        log.info(f"[NoOp] Model change: {model_name} from {dag_id}")

    def process_all_changed_models(self):
        return []


class SQSModelChangeTracker(BaseModelChangeTracker):
    """
    Tracks dbt model changes via AWS SQS FIFO queue.

    Messages are consumed by a downstream DAG that re-runs
    only the changed models (incremental dbt builds).
    """

    def __init__(self, queue_url: str, conn_id: str = "sqs_default"):
        self.queue_url = queue_url
        self.conn_id = conn_id

    def capture_model_change(self, model_name, dag_id, execution_date):
        from common.hooks.sqs_hook import SimpleSQSClient

        client = SimpleSQSClient(conn_id=self.conn_id, queue_url=self.queue_url)
        message = {
            "model_name": model_name,
            "dag_id": dag_id,
            "execution_date": execution_date,
            "event": "model_changed",
        }
        client.send_message(
            body=json.dumps(message),
            message_group_id="dbt_model_changes",
        )
        log.info(f"SQS: Published model change for {model_name}")

    def process_all_changed_models(self):
        from common.hooks.sqs_hook import SimpleSQSClient

        client = SimpleSQSClient(conn_id=self.conn_id, queue_url=self.queue_url)
        messages = client.receive_all_messages(max_per_call=10)
        models = []
        for msg in messages:
            body = json.loads(msg["Body"])
            models.append(body["model_name"])
        # Deduplicate
        return list(set(models))


class AzureQueueModelChangeTracker(BaseModelChangeTracker):
    """
    Tracks dbt model changes via Azure Storage Queue.
    Same interface as SQS tracker for cloud-agnostic DAG code.
    """

    def __init__(self, queue_name: str, conn_id: str = "azure_queue_default"):
        self.queue_name = queue_name
        self.conn_id = conn_id

    def capture_model_change(self, model_name, dag_id, execution_date):
        from common.hooks.azure_queue_hook import AzureStorageQueueHook

        hook = AzureStorageQueueHook(conn_id=self.conn_id)
        message = json.dumps(
            {"model_name": model_name, "dag_id": dag_id, "execution_date": execution_date}
        )
        hook.send_message(queue_name=self.queue_name, message=message)
        log.info(f"Azure Queue: Published model change for {model_name}")

    def process_all_changed_models(self):
        from common.hooks.azure_queue_hook import AzureStorageQueueHook

        hook = AzureStorageQueueHook(conn_id=self.conn_id)
        messages = hook.receive_messages(queue_name=self.queue_name, max_messages=32)
        models = list(set(json.loads(m.content)["model_name"] for m in messages))
        return models


def get_tracker() -> BaseModelChangeTracker:
    """
    Factory: returns the appropriate tracker based on cloud environment.
    Falls back to NoOp if queue URL is not configured.
    """
    if AIRFLOW_CLOUD == Cloud.AWS:
        queue_url = Variable.get("model_change_tracker_sqs_queue_url", default_var="")
        if queue_url:
            return SQSModelChangeTracker(queue_url=queue_url)
    elif AIRFLOW_CLOUD == Cloud.AZURE:
        queue_name = Variable.get("model_change_tracker_queue_name", default_var="")
        if queue_name:
            return AzureQueueModelChangeTracker(queue_name=queue_name)

    return NoOpModelChangeTracker()
