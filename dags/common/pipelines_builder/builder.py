"""
Generic DAG Builder — scaffolds complete data pipelines from configuration.

Demonstrates:
- Cookie-cutter DAG generation from a declarative config
- Full pipeline: Sense → Ingest → Normalize → Validate → Load → Transform
- Source-agnostic sensor configuration (AWS/Azure/SFTP)
- Great Expectations validation integration
- Data Vault loading with dynamic task mapping
- DBT model execution post-load
- Email failure notification with templated HTML
"""
from datetime import timedelta
from typing import Dict, List, Optional, Type

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

from common.constants import DataSourceType, FileFormat
from common.defaults import default_dag_args, on_dag_failure_callback


def generic_dag(
    dag_id: str,
    schedule: str,
    owner: str,
    description: str = "",
    # --- Source configuration ---
    source_type: DataSourceType = DataSourceType.AWS,
    source_conn_id: str = "",
    source_bucket: str = "",
    source_key: str = "",
    source_file_format: str = FileFormat.CSV,
    # --- Normalization ---
    normalizer_class: Optional[Type] = None,
    normalizer_kwargs: Optional[dict] = None,
    # --- Validation ---
    expectation_suite: Optional[str] = None,
    validation_hard_fail: bool = True,
    # --- Data Vault Loading ---
    datavault_config: Optional[str] = None,
    dynamic_task_mapping: bool = False,
    # --- DBT Transform ---
    dbt_select: Optional[str] = None,
    dbt_vars: Optional[dict] = None,
    # --- Notifications ---
    slack_channel: str = "",
    failure_email: Optional[str] = None,
    # --- Advanced ---
    tags: Optional[List[str]] = None,
    catchup: bool = False,
    max_active_runs: int = 1,
) -> DAG:
    """
    Build a complete data pipeline DAG from declarative parameters.

    Pipeline stages (each optional based on config):
    1. SENSE   — detect source file arrival
    2. INGEST  — copy raw file to staging area
    3. NORMALIZE — convert to Parquet with column mapping
    4. VALIDATE — run Great Expectations suite
    5. LOAD    — merge into Data Vault (hub/link/satellite)
    6. TRANSFORM — run dbt models
    7. NOTIFY  — send completion/failure alerts
    """
    dag_args = default_dag_args(owner=owner, slack_channel=slack_channel)

    with DAG(
        dag_id=dag_id,
        default_args=dag_args,
        schedule=schedule,
        description=description,
        catchup=catchup,
        max_active_runs=max_active_runs,
        on_failure_callback=on_dag_failure_callback,
        tags=tags or [],
    ) as dag:

        start = EmptyOperator(task_id="start")
        end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

        # --- Stage 1: Sense source file ---
        if source_type != DataSourceType.CUSTOMIZED:
            from common.sensors.sense_or_config import (
                SensorConfig,
                build_sense_or_config_task_group,
            )

            sensor_config = SensorConfig(
                source_type=source_type,
                source_conn_id=source_conn_id,
                source_bucket=source_bucket,
                source_key=source_key,
            )
            sense_group = build_sense_or_config_task_group(
                config=sensor_config, group_id="sense_source", dag=dag
            )
            start >> sense_group
            last_task = sense_group
        else:
            last_task = start

        # --- Stage 2 & 3: Ingest + Normalize to Parquet ---
        if normalizer_class or source_file_format != FileFormat.PARQUET:
            from common.operators.cloud_data_to_parquet_operator import (
                CloudDataToCloudParquetOperator,
            )

            normalize = CloudDataToCloudParquetOperator(
                task_id="normalize_to_parquet",
                source_key="{{ task_instance.xcom_pull(task_ids='sense_source.push_xcom_paths')['source_key'] }}",
                destination_key=f"staging/{dag_id}/{{{{ ds_nodash }}}}/data.parquet",
                source_bucket=source_bucket,
                destination_bucket=source_bucket,
                file_format=source_file_format,
                normalizer_class=normalizer_class,
                normalizer_kwargs=normalizer_kwargs or {},
            )
            last_task >> normalize
            last_task = normalize

        # --- Stage 4: Validate with Great Expectations ---
        if expectation_suite:
            from common.great_expectations.operators import DataQualityOperator

            validate = DataQualityOperator(
                task_id="validate_data_quality",
                expectation_suite_name=expectation_suite,
                data_path=f"staging/{dag_id}/{{{{ ds_nodash }}}}/data.parquet",
                hard_fail=validation_hard_fail,
                slack_channel=slack_channel,
            )
            last_task >> validate
            last_task = validate

        # --- Stage 5: Load to Data Vault ---
        if datavault_config:
            from common.factories.task_factory import datavault_load_task

            dv_load = datavault_load_task(
                task_id="load_to_datavault",
                config=datavault_config,
                stage_path=f"staging/{dag_id}/{{{{ ds_nodash }}}}/data.parquet",
                dynamic_task_mapping=dynamic_task_mapping,
            )
            last_task >> dv_load
            last_task = dv_load

        # --- Stage 6: DBT Transform ---
        if dbt_select:
            from common.dbt.dbt_operator import DbtOperator

            transform = DbtOperator(
                task_id="run_dbt_models",
                dbt_command="run",
                dbt_select=dbt_select,
                dbt_vars=dbt_vars,
                track_model_changes=True,
            )
            last_task >> transform
            last_task = transform

        # --- Stage 7: End ---
        last_task >> end

    return dag
