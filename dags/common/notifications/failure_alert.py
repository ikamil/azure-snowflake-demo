"""
Failure notification system with multi-channel alerting.

Demonstrates:
- Slack notification for DAG/task failures
- Sentry integration for exception tracking
- SLA miss notifications with blocking task details
- DBT-specific error reporting
- Notification context objects for structured alert data
- Environment-aware channel routing (prod vs staging)
"""
import logging
from dataclasses import dataclass
from typing import Optional

from airflow.models import Variable

from common.defaults import AIRFLOW_ENV, IS_PROD, IS_STAGING

log = logging.getLogger(__name__)


@dataclass
class DagNotificationContext:
    """Context for DAG-level failure alerts."""
    dag_id: str
    execution_date: str
    run_id: str
    error: str = ""


@dataclass
class TaskNotificationContext:
    """Context for task-level failure alerts."""
    dag_id: str
    task_id: str
    execution_date: str
    run_id: str
    try_number: int = 1
    exception: str = ""
    log_url: str = ""


@dataclass
class DbtNotificationContext:
    """Context for dbt execution failure alerts."""
    dag_id: str
    model_name: str
    dbt_command: str
    error_output: str = ""


@dataclass
class SlaNotificationContext:
    """Context for SLA miss alerts."""
    dag_id: str
    task_list: str
    blocking_tasks: str


def send_dag_failure_notification(context: DagNotificationContext, channel: str = "") -> None:
    """Send Slack notification for DAG failure."""
    resolved_channel = _resolve_channel(channel)
    if not resolved_channel:
        return

    message = (
        f":red_circle: *DAG Failure*\n"
        f"*DAG:* {context.dag_id}\n"
        f"*Date:* {context.execution_date}\n"
        f"*Run:* {context.run_id}\n"
        f"*Error:* {context.error[:500] if context.error else 'See logs'}"
    )
    _post_to_slack(resolved_channel, message)


def send_task_failure_notification(context: TaskNotificationContext, channel: str = "") -> None:
    """Send Slack + Sentry notification for task failure."""
    resolved_channel = _resolve_channel(channel)
    if resolved_channel:
        message = (
            f":warning: *Task Failure*\n"
            f"*DAG:* {context.dag_id}\n"
            f"*Task:* {context.task_id}\n"
            f"*Attempt:* {context.try_number}\n"
            f"*Error:* {context.exception[:300] if context.exception else 'See logs'}\n"
            f"*Logs:* {context.log_url}"
        )
        _post_to_slack(resolved_channel, message)

    # Also send to Sentry
    if Variable.get("alert_sentry_enabled", default_var="false") == "true":
        _send_sentry_event(context)


def send_sla_miss_notification(context: SlaNotificationContext, channel: str = "") -> None:
    """Send Slack notification for SLA miss."""
    resolved_channel = _resolve_channel(channel)
    if not resolved_channel:
        return

    message = (
        f":clock3: *SLA Miss*\n"
        f"*DAG:* {context.dag_id}\n"
        f"*Missed tasks:* {context.task_list}\n"
        f"*Blocking tasks:* {context.blocking_tasks}"
    )
    _post_to_slack(resolved_channel, message)


def send_dbt_error_notification(context: DbtNotificationContext, channel: str = "") -> None:
    """Send detailed dbt error notification with model-level info."""
    resolved_channel = _resolve_channel(channel)
    if not resolved_channel:
        return

    message = (
        f":dbt: *DBT Failure*\n"
        f"*DAG:* {context.dag_id}\n"
        f"*Model:* {context.model_name}\n"
        f"*Command:* {context.dbt_command}\n"
        f"```{context.error_output[:1000]}```"
    )
    _post_to_slack(resolved_channel, message)


def _resolve_channel(channel: str) -> str:
    """Resolve alert channel based on environment."""
    if not channel:
        channel = "alerts-data-team"

    if Variable.get("slack_alert_enabled", default_var="false") != "true":
        return ""

    if IS_STAGING:
        return f"{channel}-staging"
    return channel


def _post_to_slack(channel: str, message: str) -> None:
    """Post message to Slack channel."""
    log.info(f"Slack [{channel}]: {message[:200]}...")
    # In production: SlackWebhookHook(conn_id).send(text=message, channel=channel)


def _send_sentry_event(context: TaskNotificationContext) -> None:
    """Send exception event to Sentry."""
    log.info(f"Sentry: {context.dag_id}.{context.task_id} - {context.exception[:100]}")
    # In production: sentry_sdk.capture_exception(...)
