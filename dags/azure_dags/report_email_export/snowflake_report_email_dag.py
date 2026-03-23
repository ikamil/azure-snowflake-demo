"""
DAG: Snowflake Query → Report Email Export

Demonstrates:
- Snowflake query execution with results export
- CSV/Excel report generation from query results
- Email delivery via SES/SMTP
- Scheduled reporting with parameterized queries
- Jinja2 template interpolation in SQL

Pattern: Snowflake query → Format as Excel → Email to recipients
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

from common.constants import DAGInterval
from common.defaults import Team, default_dag_args, on_dag_failure_callback

DAG_ID = "weekly_sales_report_email"

REPORT_SQL = """
    SELECT
        region_name,
        product_category,
        SUM(units_sold) AS total_units,
        SUM(gross_revenue) AS total_revenue,
        COUNT(DISTINCT store_code) AS store_count
    FROM analytics.weekly_sales_summary
    WHERE week_end_date = '{{ ds }}'
    GROUP BY region_name, product_category
    ORDER BY total_revenue DESC;
"""

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.ANALYTICS),
    schedule=DAGInterval.WEEKLY_MONDAY,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    on_failure_callback=on_dag_failure_callback,
    tags=["reporting", "email", "snowflake"],
) as dag:

    start = EmptyOperator(task_id="start")

    # 1. Execute Snowflake query and export to Excel
    # In production: SnowflakeToCSVExcelEmailOperator
    # - Runs query, converts to XLSX, emails via SES
    # - Supports: dynamic recipients, zip compression for large files,
    #   empty-result templates, HTML email body
    generate_report = EmptyOperator(
        task_id="generate_and_email_report",
        # SnowflakeToReportFileEmailOperator(
        #     sql=REPORT_SQL,
        #     recipients=["team@example.com"],
        #     subject="Weekly Sales Report - {{ ds }}",
        #     output_format="xlsx",
        #     snowflake_conn_id="snowflake_default",
        #     ses_conn_id="ses_default",
        #     compress=True,  # zip for SES 10MB limit
        # )
    )

    end = EmptyOperator(task_id="end")
    start >> generate_report >> end
