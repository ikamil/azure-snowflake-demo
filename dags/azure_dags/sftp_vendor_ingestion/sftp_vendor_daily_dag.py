"""
DAG: SFTP Vendor Daily Ingestion

Demonstrates:
- SFTP file sensor → Azure Blob transfer → Parquet normalization
- Great Expectations validation before warehouse load
- Data Vault loading (hub + satellite tables)
- DBT model execution post-load
- Full pipeline with failure callbacks

Pattern: SFTP → Cloud Storage → Normalize → Validate → Data Vault → dbt
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.providers.sftp.operators.sftp_to_wasb import SFTPToWasbOperator

from common.constants import DAGInterval, DataSourceType, FileFormat, Pools
from common.defaults import (
    Team,
    default_dag_args,
    on_dag_failure_callback,
    sla_miss_callback,
)
from common.operators.cloud_data_to_parquet_operator import CloudDataToCloudParquetOperator
from common.great_expectations.operators import DataQualityOperator
from common.dbt.dbt_operator import DbtOperator
from common.normalizers.csv_normalizer import CsvNormalizer

DAG_ID = "sftp_vendor_alpha_daily_load"
SFTP_PATH = "/outbound/daily_sales/sales_{{ ds_nodash }}.csv"
BLOB_CONTAINER = "raw-vendor-data"
BLOB_PATH = "vendor_alpha/sales/{{ ds_nodash }}/raw_sales.csv"
STAGING_PATH = "staging/vendor_alpha/sales/{{ ds_nodash }}/sales.parquet"

# Column mapping: source CSV headers → standardized schema
COLUMN_MAP = {
    "store_id": "location_code",
    "sku": "product_code",
    "qty_sold": "units_sold",
    "revenue": "gross_revenue",
    "sale_date": "transaction_date",
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.RETAIL_PLATFORM),
    schedule=DAGInterval.START_OF_DAY,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    sla_miss_callback=sla_miss_callback,
    tags=["retail", "sftp", "vendor_alpha"],
) as dag:

    start = EmptyOperator(task_id="start")

    # 1. Sense: wait for file on SFTP server
    sense_file = SFTPSensor(
        task_id="sense_sftp_file",
        sftp_conn_id="sftp_vendor_alpha",
        path=SFTP_PATH,
        poke_interval=300,
        timeout=14400,  # 4 hours
        mode="reschedule",  # Free worker slot while waiting
    )

    # 2. Transfer: SFTP → Azure Blob Storage
    transfer_to_blob = SFTPToWasbOperator(
        task_id="transfer_sftp_to_blob",
        sftp_conn_id="sftp_vendor_alpha",
        sftp_path=SFTP_PATH,
        container_name=BLOB_CONTAINER,
        blob_name=BLOB_PATH,
        wasb_conn_id="blob_storage_default",
    )

    # 3. Normalize: CSV → Parquet with column mapping
    normalize = CloudDataToCloudParquetOperator(
        task_id="normalize_csv_to_parquet",
        source_key=BLOB_PATH,
        destination_key=STAGING_PATH,
        source_bucket=BLOB_CONTAINER,
        destination_bucket=BLOB_CONTAINER,
        file_format=FileFormat.CSV,
        normalizer_class=CsvNormalizer,
        normalizer_kwargs={
            "column_mapping": COLUMN_MAP,
            "delimiter": ",",
            "type_mapping": {
                "units_sold": "numeric",
                "gross_revenue": "numeric",
                "transaction_date": "datetime",
            },
        },
    )

    # 4. Validate: Great Expectations data quality check
    validate = DataQualityOperator(
        task_id="validate_sales_quality",
        expectation_suite_name="vendor_sales_suite",
        data_path=STAGING_PATH,
        hard_fail=True,
        slack_channel="alerts-data-team",
    )

    # 5. Load: Data Vault (hub + satellite)
    load_dv = EmptyOperator(task_id="load_datavault")
    # In production: DataVaultOperator with YAML config

    # 6. Transform: dbt models
    run_dbt = DbtOperator(
        task_id="run_dbt_vendor_sales",
        dbt_command="run",
        dbt_select="tag:vendor_alpha_sales",
        track_model_changes=True,
        pool=Pools.DBT_BUILD,
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # Pipeline wiring
    start >> sense_file >> transfer_to_blob >> normalize >> validate >> load_dv >> run_dbt >> end
