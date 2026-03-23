"""
DAG: SQS-Triggered DBT Model Execution

Demonstrates:
- SQS queue consumer for event-driven dbt runs
- Model change tracker integration
- Dynamic model selection from queue messages
- Selective dbt execution (only changed models)
- Queue-based decoupling between ingestion and transformation

Pattern: Poll SQS queue → Parse model names → Run dbt for changed models
"""
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowSkipException

from common.constants import DAGInterval
from common.defaults import Team, default_dag_args, on_dag_failure_callback
from common.dbt.dbt_operator import DbtOperator
from common.dbt.model_change_tracker import get_tracker

DAG_ID = "sqs_dbt_changed_models_runner"

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule=DAGInterval.EVERY_5_MINUTES,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["sqs", "dbt", "event_driven"],
) as dag:

    start = EmptyOperator(task_id="start")

    @task(task_id="consume_model_changes")
    def consume_queue(**context) -> list:
        """
        Poll the model-change queue and return list of models to rebuild.
        Deduplicates models if the same one was notified multiple times.
        """
        tracker = get_tracker()
        changed_models = tracker.process_all_changed_models()

        if not changed_models:
            raise AirflowSkipException("No changed models in queue")

        context["task_instance"].log.info(
            f"Found {len(changed_models)} changed models: {changed_models}"
        )
        return changed_models

    @task(task_id="build_dbt_select")
    def build_select(models: list) -> str:
        """
        Convert list of model names to a dbt --select expression.
        Example: ["model_a", "model_b"] → "model_a model_b"
        """
        return " ".join(models)

    @task(task_id="run_changed_models")
    def run_dbt(select_expr: str, **context):
        """Execute dbt run for the changed models."""
        if not select_expr:
            raise AirflowSkipException("No models to run")

        # In production: DbtOperator with dynamic select
        context["task_instance"].log.info(
            f"Running dbt: dbt run --select {select_expr}"
        )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # Pipeline
    models = consume_queue()
    select = build_select(models)
    start >> models
    run_dbt(select) >> end
