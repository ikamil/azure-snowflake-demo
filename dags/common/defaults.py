"""
Default DAG/task arguments, callback functions, and shared configuration.

Demonstrates:
- Centralized default_args with retry logic
- Multi-level failure callbacks (DAG, task, SLA)
- Monte Carlo Data integration for data observability
- SQS-based event notifications on data updates
- Team-specific alert routing
- Environment-aware configuration (dev/staging/prod)
"""
import json
import os
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional

from airflow.models import Variable

from common.constants import Cloud, Environment, SlackTags

# ---------------------------------------------------------------------------
# Environment Detection
# ---------------------------------------------------------------------------
AIRFLOW_ENV = os.environ.get("AIRFLOW_ENV", Environment.DEV)
AIRFLOW_CLOUD = os.environ.get("AIRFLOW_CLOUD", Cloud.LOCAL)
IS_PROD = AIRFLOW_ENV == Environment.PROD
IS_STAGING = AIRFLOW_ENV == Environment.STAGING
IS_DEV = AIRFLOW_ENV == Environment.DEV
IS_LOCAL_DEV = AIRFLOW_CLOUD == Cloud.LOCAL

RETRY_COUNT = 3
RETRY_DELAY_MINUTES = 5


# ---------------------------------------------------------------------------
# Team Enum — used for ownership, alert routing, pool defaults
# ---------------------------------------------------------------------------
class Team(str, Enum):
    DATA_PLATFORM = "data_platform"
    RETAIL_PLATFORM = "retail_platform"
    DEMAND_ENGINEERING = "demand_engineering"
    SUPPLY_CHAIN = "supply_chain"
    INTERNATIONAL = "international"
    PRODUCT_CATALOG = "product_catalog"
    ANALYTICS = "analytics"


# ---------------------------------------------------------------------------
# Default Arguments
# ---------------------------------------------------------------------------
def default_task_args(
    owner: str = Team.DATA_PLATFORM,
    retries: int = RETRY_COUNT,
    retry_delay_minutes: int = RETRY_DELAY_MINUTES,
    execution_timeout_hours: int = 12,
) -> dict:
    """Standard task-level defaults applied to every operator."""
    return {
        "owner": owner,
        "depends_on_past": False,
        "start_date": datetime(2020, 1, 1),
        "retries": retries,
        "retry_delay": timedelta(minutes=retry_delay_minutes),
        "execution_timeout": timedelta(hours=execution_timeout_hours),
    }


def default_dag_args(
    owner: str = Team.DATA_PLATFORM,
    slack_channel: str = SlackTags.RETAIL_ALERTS,
    **overrides,
) -> dict:
    """DAG-level defaults including failure/retry callbacks."""
    args = default_task_args(owner=owner)
    args.update(
        {
            "on_failure_callback": on_task_failure_callback,
            "on_retry_callback": on_retry_callback,
        }
    )
    args.update(overrides)
    return args


# ---------------------------------------------------------------------------
# Callback Functions
# ---------------------------------------------------------------------------
def on_dag_failure_callback(context: dict) -> None:
    """
    Called when any DAG run fails.
    Sends a Slack notification and optionally a Sentry event.
    """
    dag_id = context.get("dag", {}).dag_id
    execution_date = context.get("execution_date")

    # Route to Slack
    _send_slack_alert(
        channel=_resolve_alert_channel(dag_id),
        message=f"DAG *{dag_id}* failed at {execution_date}",
    )

    # Sentry integration (if enabled)
    if Variable.get("alert_sentry_enabled", default_var="false") == "true":
        _send_sentry_notification(context)


def on_task_failure_callback(context: dict) -> None:
    """
    Called when an individual task fails.
    Sends Slack + optional Sentry notification with task details.
    """
    task_id = context.get("task_instance").task_id
    dag_id = context.get("dag", {}).dag_id
    exception = context.get("exception", "Unknown")

    _send_slack_alert(
        channel=_resolve_alert_channel(dag_id),
        message=f"Task *{task_id}* in DAG *{dag_id}* failed: {exception}",
    )


def on_retry_callback(context: dict) -> None:
    """
    Called on task retry. Detects timeout-caused retries and can
    set task to FAILED state to prevent infinite retry loops.
    """
    exception = context.get("exception")
    if exception and "timeout" in str(exception).lower():
        # Timeout-caused retries may not recover — mark as failed
        context["task_instance"].set_state("failed")


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    Triggered when a task misses its SLA deadline.
    Sends detailed Slack notification listing blocking tasks.
    """
    blocking_info = ", ".join(str(t) for t in blocking_task_list) or "none"
    _send_slack_alert(
        channel=SlackTags.RETAIL_ALERTS,
        message=f"SLA miss for DAG *{dag.dag_id}*. Blocking: {blocking_info}",
    )


# ---------------------------------------------------------------------------
# SQS Event Callbacks (data-update notifications)
# ---------------------------------------------------------------------------
def data_updated_sqs_callback(context: dict) -> None:
    """
    Posts a message to an SQS queue whenever upstream data is refreshed.
    Downstream consumers (e.g. dbt trigger DAGs) poll this queue.
    """
    queue_url = Variable.get("data_updated_sqs_url", default_var="")
    if not queue_url:
        return

    from common.hooks.sqs_hook import SimpleSQSClient

    client = SimpleSQSClient(queue_url=queue_url)
    client.send_message(
        body=json.dumps(
            {
                "dag_id": context["dag"].dag_id,
                "task_id": context["task_instance"].task_id,
                "execution_date": str(context["execution_date"]),
            }
        ),
        message_group_id="data_updates",
    )


def snowflake_table_update_sqs_callback(context: dict) -> None:
    """
    Advanced SQS callback: routes table-update notifications to
    different queues based on model configuration.

    Supports two modes:
    1. Single queue URL from 'snowflake_table_update_sqs_url' variable
       - Task params: table_names = ["SCHEMA.TABLE_A", ...]
    2. Multi-queue routing from 'model_update_sqs_urls' variable (JSON dict)
       - Task params: notify_models = ["model_x", "model_y"]
       - Routes each model to matching queue URL
    """
    task_params = context["task_instance"].params or {}

    # Mode 1: Single queue, list of table names
    single_url = Variable.get("snowflake_table_update_sqs_url", default_var="")
    table_names = task_params.get("table_names", [])
    if single_url and table_names:
        from common.hooks.sqs_hook import SimpleSQSClient

        client = SimpleSQSClient(queue_url=single_url)
        for table in table_names:
            client.send_message(
                body=json.dumps({"table": table, "dag_id": context["dag"].dag_id}),
                message_group_id="table_updates",
            )
        return

    # Mode 2: Multi-queue routing by model name
    model_urls_json = Variable.get("model_update_sqs_urls", default_var="{}")
    model_urls = json.loads(model_urls_json)
    notify_models = task_params.get("notify_models", [])
    if model_urls and notify_models:
        from common.hooks.sqs_hook import SimpleSQSClient

        for model_name in notify_models:
            for pattern, url in model_urls.items():
                if pattern in model_name:
                    client = SimpleSQSClient(queue_url=url)
                    client.send_message(
                        body=json.dumps({"model": model_name}),
                        message_group_id="model_updates",
                    )


# ---------------------------------------------------------------------------
# Monte Carlo Data (MCD) Observability Callbacks
# ---------------------------------------------------------------------------
def mcd_dag_failure_callback(context: dict) -> None:
    """Notify Monte Carlo Data of DAG failure for lineage tracking."""
    if Variable.get("monte_carlo_integration_switch", default_var="off") != "on":
        return
    # In production: calls airflow_mcd callbacks
    pass


def mcd_task_success_callback(context: dict) -> None:
    """Notify Monte Carlo Data of task success for freshness tracking."""
    if Variable.get("monte_carlo_integration_switch", default_var="off") != "on":
        return
    pass


# ---------------------------------------------------------------------------
# Team-Specific Alert Routing
# ---------------------------------------------------------------------------
DEMAND_ENG_OWNERS = {"user_a", "user_b", "user_c"}


def add_team_specific_callbacks(dag_args: dict, owner: str) -> dict:
    """
    Adds team-specific failure callbacks based on DAG owner.
    Example: demand engineering team gets alerts in a dedicated channel.
    """
    if Variable.get("team_specific_alerts_enabled", default_var="false") != "true":
        return dag_args

    if owner in DEMAND_ENG_OWNERS:
        original_callback = dag_args.get("on_failure_callback")
        dag_args["on_failure_callback"] = lambda ctx: (
            original_callback(ctx) if original_callback else None,
            _send_slack_alert("demand-eng-alerts", f"Failure in {ctx['dag'].dag_id}"),
        )
    return dag_args


# ---------------------------------------------------------------------------
# Connection IDs (centralized, environment-aware)
# ---------------------------------------------------------------------------
SNOWFLAKE_CONN_ID = "snowflake_default_conn"
S3_CONN_ID = "s3_default_conn"
BLOB_CONN_ID = "blob_default_conn"
SQS_CONN_ID = "sqs_default_conn"
SFTP_CONN_ID = "sftp_default_conn"
SLACK_CONN_ID = "slack_default_conn"
POSTGRES_CONN_ID = "postgres_default_conn"
SHAREPOINT_CONN_ID = "sharepoint_default_conn"


# ---------------------------------------------------------------------------
# Docker Image Helpers
# ---------------------------------------------------------------------------
CONTAINER_REGISTRY_HOST = "123456789.dkr.ecr.us-east-2.example.com"


def docker_image(image_name: str, tag: str = "latest", host: str = "") -> str:
    """Build fully qualified Docker image reference."""
    registry = host or Variable.get("container_registry", default_var=CONTAINER_REGISTRY_HOST)
    return f"{registry}/{image_name}:{tag}"


# ---------------------------------------------------------------------------
# Internal Helpers
# ---------------------------------------------------------------------------
def _resolve_alert_channel(dag_id: str) -> str:
    """Map DAG ID to the appropriate Slack channel."""
    exclusion_list = Variable.get("dag_alert_exclusion_list", default_var="").split(",")
    if dag_id in exclusion_list:
        return ""

    if IS_STAGING:
        return f"{SlackTags.RETAIL_ALERTS}-staging"
    return SlackTags.RETAIL_ALERTS


def _send_slack_alert(channel: str, message: str) -> None:
    """Send a Slack message via the configured connection."""
    if not channel or IS_DEV:
        return
    if Variable.get("slack_alert_enabled", default_var="false") != "true":
        return
    # In production: uses SlackWebhookHook to post message
    pass


def _send_sentry_notification(context: dict) -> None:
    """Forward non-Airflow exceptions to Sentry for tracking."""
    pass
