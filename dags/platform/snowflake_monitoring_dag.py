"""
DAG: Platform — Snowflake Warehouse Monitoring

Demonstrates:
- Platform/infrastructure DAG for cost and performance monitoring
- Snowflake INFORMATION_SCHEMA queries for warehouse utilization
- Datadog metric publishing for dashboards and alerts
- Scheduled monitoring every hour
"""
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

from common.constants import DAGInterval
from common.defaults import Team, default_dag_args

DAG_ID = "platform_snowflake_monitoring"

WAREHOUSE_USAGE_SQL = """
    SELECT
        warehouse_name,
        SUM(credits_used) AS total_credits,
        SUM(credits_used_cloud_services) AS cloud_credits,
        COUNT(*) AS query_count,
        AVG(avg_running) AS avg_concurrent_queries
    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
    WHERE start_time >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
    GROUP BY warehouse_name
    ORDER BY total_credits DESC;
"""

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule=DAGInterval.TOP_OF_HOUR,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["platform", "monitoring", "snowflake"],
) as dag:

    start = EmptyOperator(task_id="start")

    query_usage = SnowflakeOperator(
        task_id="query_warehouse_usage",
        sql=WAREHOUSE_USAGE_SQL,
        snowflake_conn_id="snowflake_admin_conn",
    )

    @task(task_id="publish_metrics_to_datadog")
    def publish_metrics(**context):
        """Publish warehouse utilization metrics to Datadog."""
        # In production: uses datadog_api_client to publish gauges
        # Metrics: snowflake.credits.used, snowflake.queries.count, etc.
        pass

    end = EmptyOperator(task_id="end")
    start >> query_usage >> publish_metrics() >> end
