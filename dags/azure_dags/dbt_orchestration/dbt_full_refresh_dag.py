"""
DAG: DBT Orchestration — Full Refresh and Documentation

Demonstrates:
- DBT operator for full model refresh
- DBT documentation generation and publishing
- Persistent volume usage for dbt docs artifacts
- Multi-stage dbt execution (run → test → docs)
- Warehouse override for heavy workloads
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from common.constants import DAGInterval, Pools
from common.defaults import Team, default_dag_args, on_dag_failure_callback
from common.dbt.dbt_operator import DbtOperator

DAG_ID = "dbt_weekly_full_refresh"

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule=DAGInterval.WEEKLY_MONDAY,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["dbt", "transformation", "weekly"],
) as dag:

    start = EmptyOperator(task_id="start")

    # Stage 1: Full refresh of all models
    dbt_run = DbtOperator(
        task_id="dbt_full_refresh",
        dbt_command="run --full-refresh",
        dbt_select="tag:weekly_refresh",
        warehouse_override="PROJECT_PROD_ANALYTICS_XL_WH",  # Large warehouse for full refresh
        pool=Pools.DBT_BUILD,
    )

    # Stage 2: Run dbt tests
    dbt_test = DbtOperator(
        task_id="dbt_run_tests",
        dbt_command="test",
        dbt_select="tag:weekly_refresh",
        pool=Pools.DBT_BUILD,
    )

    # Stage 3: Generate and publish dbt documentation
    dbt_docs = DbtOperator(
        task_id="dbt_generate_docs",
        dbt_command="docs generate",
        pool=Pools.DBT_BUILD,
    )

    end = EmptyOperator(task_id="end")

    start >> dbt_run >> dbt_test >> dbt_docs >> end
