"""
DAG: REST API Vendor Ingestion with Pagination and DuckDB Aggregation

Demonstrates:
- TaskFlow API (@dag, @task decorators) for Python-native DAGs
- REST API pagination with custom client
- DuckDB aggregation of multiple JSON responses into Parquet
- Snowflake COPY INTO loading
- BranchPythonOperator for conditional paths
"""
from datetime import datetime, timedelta
from typing import List

from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.models import Variable

from common.constants import DAGInterval, Pools
from common.defaults import Team, default_task_args, on_dag_failure_callback
from common.operators.duckdb_operator import DuckDBOperator


@dag(
    dag_id="api_vendor_beta_daily_load",
    default_args=default_task_args(owner=Team.DATA_PLATFORM),
    schedule=DAGInterval.EVERY_6_HOURS,
    start_date=datetime(2023, 6, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["api", "vendor_beta", "taskflow"],
)
def api_vendor_daily():
    """
    Pipeline: REST API → JSON files → DuckDB aggregation → Parquet → Snowflake

    Uses TaskFlow API for a more Pythonic DAG definition.
    """

    @task(task_id="check_api_availability")
    def check_api(**context) -> str:
        """Verify API is reachable and decide execution path."""
        from common.rest_clients.rest_adapter import RestAdapter

        client = RestAdapter(
            base_url=Variable.get("vendor_beta_api_base_url"),
            api_key=Variable.get("vendor_beta_api_key"),
        )
        result = client.get("health")
        if result.status_code == 200:
            return "extract_paginated_data"
        return "skip_extraction"

    @task(task_id="extract_paginated_data")
    def extract_data(**context) -> List[str]:
        """
        Extract data from paginated API.
        Writes each page as a JSON file to cloud storage.
        Returns list of file paths.
        """
        from common.rest_clients.rest_adapter import RestAdapter

        client = RestAdapter(
            base_url=Variable.get("vendor_beta_api_base_url"),
            api_key=Variable.get("vendor_beta_api_key"),
        )

        ds = context["ds"]
        page = 1
        file_paths = []

        while True:
            result = client.get(
                "orders",
                params={"date": ds, "page": page, "per_page": 1000},
            )

            if not result.data or not result.data.get("items"):
                break

            # Write page to cloud storage
            import json

            path = f"raw/vendor_beta/orders/{ds}/page_{page:04d}.json"
            # In production: upload to S3/Azure Blob
            file_paths.append(path)
            page += 1

        return file_paths

    @task(task_id="aggregate_with_duckdb")
    def aggregate_pages(file_paths: List[str], **context) -> str:
        """
        Use DuckDB to aggregate all JSON pages into a single Parquet file.
        DuckDB reads directly from cloud storage — no local disk needed.
        """
        ds = context["ds"]
        output_path = f"staging/vendor_beta/orders/{ds}/orders.parquet"

        # DuckDB query to read all JSON files and write Parquet
        sql = f"""
            SELECT
                order_id,
                product_code,
                quantity,
                unit_price,
                quantity * unit_price AS total_amount,
                order_date,
                store_location
            FROM read_json_auto('raw/vendor_beta/orders/{ds}/page_*.json')
        """

        # In production: DuckDBOperator with cloud FS registration
        return output_path

    @task(task_id="load_to_snowflake")
    def load_to_warehouse(parquet_path: str, **context):
        """
        Load Parquet file into Snowflake staging table using COPY INTO.
        """
        from common.hooks.snowflake_hook import TaggedSnowflakeHook

        hook = TaggedSnowflakeHook.from_context(context)

        copy_sql = f"""
            COPY INTO RAW.STG_VENDOR_BETA_ORDERS
            FROM @cloud_stage/{parquet_path}
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            ON_ERROR = CONTINUE;
        """
        hook.run(copy_sql)

    # --- Branch: API available or skip ---
    branch = BranchPythonOperator(
        task_id="branch_api_check",
        python_callable=lambda: "extract_paginated_data",
    )

    skip = EmptyOperator(task_id="skip_extraction")
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # Pipeline wiring (TaskFlow style)
    api_check = check_api()
    pages = extract_data()
    parquet = aggregate_pages(pages)
    load_to_warehouse(parquet) >> end
    skip >> end


# Instantiate the DAG
api_vendor_dag = api_vendor_daily()
