"""
DAG: Batch Multi-File Processing with Dynamic Task Mapping

Demonstrates:
- Dynamic task mapping (Airflow 2.x) for processing N files in parallel
- Batch file listing and expansion
- Processing multiple vendor files arriving at different times
- Fan-out / fan-in pattern with TaskGroup
- Configurable via pipeline builder

Pattern: List files → [Map] Process each file → [Reduce] Aggregate → Load
"""
from datetime import datetime
from typing import List

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

from common.constants import DAGInterval, FileFormat
from common.defaults import Team, default_dag_args, on_dag_failure_callback

DAG_ID = "batch_multi_file_processor"

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.RETAIL_PLATFORM),
    schedule=DAGInterval.EVERY_4_HOURS,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["batch", "dynamic_mapping", "multi_file"],
) as dag:

    start = EmptyOperator(task_id="start")

    @task(task_id="list_new_files")
    def list_files(**context) -> List[str]:
        """
        List all unprocessed files from the landing zone.
        Returns a list of cloud storage keys for dynamic task mapping.
        """
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        hook = S3Hook(aws_conn_id="s3_default")
        ds = context["ds_nodash"]

        keys = hook.list_keys(
            bucket_name="data-lake-landing",
            prefix=f"vendor_delta/daily/{ds}/",
            delimiter="/",
        )

        # Filter for CSV files only
        csv_keys = [k for k in (keys or []) if k.endswith(".csv")]
        context["task_instance"].log.info(f"Found {len(csv_keys)} files to process")
        return csv_keys

    @task(task_id="process_file")
    def process_single_file(file_key: str, **context) -> dict:
        """
        Process a single file: read, normalize, write Parquet.
        This task is dynamically mapped — one instance per file.
        """
        import pandas as pd

        # Read from cloud storage
        # ... normalize ...

        output_key = file_key.replace(".csv", ".parquet").replace("landing", "staging")
        return {"source": file_key, "output": output_key, "rows": 0}

    @task(task_id="aggregate_results")
    def aggregate(results: List[dict], **context):
        """
        Aggregate processing results and report summary.
        Fan-in step after all dynamic tasks complete.
        """
        total_files = len(results)
        total_rows = sum(r.get("rows", 0) for r in results)
        context["task_instance"].log.info(
            f"Processed {total_files} files, {total_rows} total rows"
        )
        return {"total_files": total_files, "total_rows": total_rows}

    @task(task_id="load_to_warehouse")
    def load(summary: dict, **context):
        """Merge all staged Parquet files into warehouse table."""
        pass

    end = EmptyOperator(task_id="end")

    # Dynamic task mapping: process_single_file runs once per file
    files = list_files()
    processed = process_single_file.expand(file_key=files)
    summary = aggregate(processed)

    start >> files
    load(summary) >> end
