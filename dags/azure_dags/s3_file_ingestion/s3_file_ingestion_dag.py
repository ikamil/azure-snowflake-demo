"""
DAG: S3 File Ingestion with Sensor, Validation, and Data Vault Load

Demonstrates:
- S3KeySensor for file arrival detection
- Sense-or-Config TaskGroup for flexible source configuration
- CloudDataToCloudParquetOperator for format conversion
- Great Expectations hard-fail validation
- DataVault loading (hub/link/satellite) from YAML config
- DBT model execution post-load
- SQS callback for downstream notification

Pattern: S3 Sensor → Parquet → Validate → Data Vault → dbt → SQS notify
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

from common.constants import DAGInterval, DataSourceType, FileFormat, Pools
from common.defaults import (
    Team,
    default_dag_args,
    on_dag_failure_callback,
    snowflake_table_update_sqs_callback,
)
from common.operators.cloud_data_to_parquet_operator import CloudDataToCloudParquetOperator
from common.great_expectations.operators import DataQualityOperator
from common.dbt.dbt_operator import DbtOperator
from common.normalizers.data_normalizer import DataNormalizer

DAG_ID = "s3_vendor_gamma_ingestion"
S3_BUCKET = "data-lake-raw"
S3_KEY = "vendor_gamma/daily_inventory/{{ ds_nodash }}/*.csv"
STAGING_KEY = "staging/vendor_gamma/inventory/{{ ds_nodash }}/data.parquet"

# Normalizer config: rename and type-cast columns
NORMALIZER_CONFIG = {
    "column_mapping": {
        "Item_Code": "product_code",
        "Warehouse": "location_code",
        "On_Hand_Qty": "quantity_on_hand",
        "In_Transit_Qty": "quantity_in_transit",
        "Report_Date": "report_date",
    },
    "type_mapping": {
        "quantity_on_hand": "numeric",
        "quantity_in_transit": "numeric",
        "report_date": "datetime",
    },
    "drop_unmapped_columns": True,
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.SUPPLY_CHAIN),
    schedule=DAGInterval.START_OF_DAY,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=on_dag_failure_callback,
    tags=["s3", "supply_chain", "vendor_gamma"],
) as dag:

    start = EmptyOperator(task_id="start")

    # 1. Sense: wait for files on S3
    sense = S3KeySensor(
        task_id="sense_s3_file",
        bucket_key=S3_KEY,
        bucket_name=S3_BUCKET,
        aws_conn_id="s3_default",
        wildcard_match=True,
        poke_interval=300,
        timeout=7200,
        mode="reschedule",
    )

    # 2. Normalize: CSV → Parquet with column mapping
    normalize = CloudDataToCloudParquetOperator(
        task_id="normalize_to_parquet",
        source_key=S3_KEY,
        destination_key=STAGING_KEY,
        source_bucket=S3_BUCKET,
        destination_bucket=S3_BUCKET,
        file_format=FileFormat.CSV,
        normalizer_class=DataNormalizer,
        normalizer_kwargs=NORMALIZER_CONFIG,
    )

    # 3. Validate: Great Expectations
    validate = DataQualityOperator(
        task_id="validate_inventory_quality",
        expectation_suite_name="inventory_expectations",
        data_path=STAGING_KEY,
        hard_fail=True,
        slack_channel="sc-data-alerts",
    )

    # 4. Load: Data Vault tables
    load_dv = EmptyOperator(
        task_id="load_datavault_inventory",
        # In production: DataVaultOperator with config="inventory_v2"
        # Loads: h_product, h_location, l_product_location, lsat_inventory
        params={
            "table_names": ["DV_RAW.H_PRODUCT", "DV_RAW.LSAT_INVENTORY"],
            "notify_bv_models": ["inventory_snapshot"],
        },
    )

    # 5. Transform: dbt business vault models
    transform = DbtOperator(
        task_id="run_dbt_inventory_models",
        dbt_command="run",
        dbt_select="tag:inventory",
        dbt_vars={"load_date": "{{ ds }}"},
        track_model_changes=True,
        pool=Pools.DBT_BUILD,
    )

    # 6. Notify: SQS callback for downstream consumers
    notify = EmptyOperator(
        task_id="notify_downstream",
        on_success_callback=snowflake_table_update_sqs_callback,
        params={
            "table_names": ["BV.INVENTORY_SNAPSHOT", "BV.INVENTORY_DAILY"],
        },
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> sense >> normalize >> validate >> load_dv >> transform >> notify >> end
