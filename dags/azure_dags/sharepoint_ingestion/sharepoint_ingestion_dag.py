"""
DAG: SharePoint Document Ingestion

Demonstrates:
- SharePointSensor for file arrival detection
- SharePointToCloudOperator for document transfer
- Excel file normalization (xlsx → Parquet)
- Integration with analytics vendor data shared via SharePoint

Pattern: SharePoint sensor → Download → Normalize Excel → Load
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from common.constants import DAGInterval, FileFormat
from common.defaults import Team, default_dag_args, on_dag_failure_callback
from common.operators.sharepoint_to_cloud_operator import SharePointToCloudOperator
from common.operators.cloud_data_to_parquet_operator import CloudDataToCloudParquetOperator
from common.normalizers.data_normalizer import DataNormalizer

DAG_ID = "sharepoint_analytics_weekly_report"

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.ANALYTICS),
    schedule=DAGInterval.WEEKLY_MONDAY,
    start_date=datetime(2023, 6, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["sharepoint", "analytics", "weekly"],
) as dag:

    start = EmptyOperator(task_id="start")

    # 1. Sense: SharePoint file sensor (simplified)
    # In production: SharepointSensor with site_id + drive_id + path
    sense = EmptyOperator(task_id="sense_sharepoint_file")

    # 2. Download: SharePoint → Azure Blob
    download = SharePointToCloudOperator(
        task_id="download_from_sharepoint",
        sharepoint_conn_id="sharepoint_analytics_vendor",
        sharepoint_path="/Shared Documents/Weekly Reports/report_{{ ds }}.xlsx",
        destination_key="raw/analytics_vendor/reports/{{ ds_nodash }}/report.xlsx",
        destination_bucket="data-lake-raw",
    )

    # 3. Normalize: Excel → Parquet
    normalize = CloudDataToCloudParquetOperator(
        task_id="normalize_excel_to_parquet",
        source_key="raw/analytics_vendor/reports/{{ ds_nodash }}/report.xlsx",
        destination_key="staging/analytics_vendor/reports/{{ ds_nodash }}/report.parquet",
        source_bucket="data-lake-raw",
        destination_bucket="data-lake-raw",
        file_format=FileFormat.EXCEL,
        normalizer_class=DataNormalizer,
        normalizer_kwargs={
            "column_mapping": {
                "Market": "market_name",
                "Category": "category_code",
                "Dollar Sales": "dollar_sales",
                "Unit Sales": "unit_sales",
                "Week Ending": "week_end_date",
            },
            "type_mapping": {
                "dollar_sales": "numeric",
                "unit_sales": "numeric",
                "week_end_date": "datetime",
            },
        },
    )

    # 4. Load to warehouse
    load = EmptyOperator(task_id="load_to_warehouse")

    end = EmptyOperator(task_id="end")

    start >> sense >> download >> normalize >> load >> end
