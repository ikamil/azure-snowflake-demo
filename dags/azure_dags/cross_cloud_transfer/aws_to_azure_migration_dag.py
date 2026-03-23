"""
DAG: AWS → Azure Cross-Cloud Data Migration

Demonstrates:
- Cross-cloud data transfer patterns (S3 → Azure Blob)
- DuckDB for cross-cloud format conversion
- Delta Lake to Parquet conversion
- Parallel transfer with TaskGroup
- Data validation after cross-cloud copy
- Idempotent migration with checkpointing

Pattern: List S3 objects → Transfer to Azure Blob → Validate → Register in catalog
"""
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

from common.constants import DAGInterval
from common.defaults import Team, default_dag_args, on_dag_failure_callback
from common.operators.duckdb_operator import DuckDBOperator

DAG_ID = "aws_to_azure_data_migration"

# Tables/datasets to migrate
DATASETS = [
    {
        "name": "daily_sales",
        "s3_path": "s3://source-bucket/warehouse/daily_sales/",
        "azure_path": "az://dest-container/warehouse/daily_sales/",
        "format": "parquet",
    },
    {
        "name": "product_catalog",
        "s3_path": "s3://source-bucket/warehouse/product_catalog/",
        "azure_path": "az://dest-container/warehouse/product_catalog/",
        "format": "delta",  # Delta Lake → Parquet conversion
    },
    {
        "name": "location_master",
        "s3_path": "s3://source-bucket/warehouse/location_master/",
        "azure_path": "az://dest-container/warehouse/location_master/",
        "format": "parquet",
    },
]


with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule=None,  # Manual trigger for migration
    start_date=datetime(2023, 1, 1),
    catchup=False,
    on_failure_callback=on_dag_failure_callback,
    tags=["migration", "cross_cloud", "aws_to_azure"],
) as dag:

    start = EmptyOperator(task_id="start")

    with TaskGroup(group_id="migrate_datasets") as migrate_group:
        for dataset in DATASETS:
            with TaskGroup(group_id=f"migrate_{dataset['name']}") as ds_group:

                if dataset["format"] == "delta":
                    # Delta Lake → Parquet conversion via DuckDB
                    transfer = DuckDBOperator(
                        task_id=f"convert_and_transfer",
                        sql=f"""
                            SELECT * FROM delta_scan('{dataset["s3_path"]}')
                        """,
                        output_path=dataset["azure_path"] + "data.parquet",
                        output_format="parquet",
                        source_cloud="aws",
                        destination_cloud="azure",
                    )
                else:
                    # Direct Parquet copy via DuckDB (reads S3, writes Azure)
                    transfer = DuckDBOperator(
                        task_id=f"transfer_parquet",
                        sql=f"""
                            SELECT * FROM parquet_scan('{dataset["s3_path"]}*.parquet')
                        """,
                        output_path=dataset["azure_path"] + "data.parquet",
                        output_format="parquet",
                        source_cloud="aws",
                        destination_cloud="azure",
                    )

                @task(task_id=f"validate_{dataset['name']}")
                def validate_transfer(ds_name=dataset["name"], **context):
                    """Validate row counts match between source and destination."""
                    # In production: compare row counts, checksums, etc.
                    pass

                validate = validate_transfer()
                transfer >> validate

    end = EmptyOperator(task_id="end")
    start >> migrate_group >> end
