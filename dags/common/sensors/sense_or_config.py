"""
Flexible Sensor Framework: Sense-or-Config TaskGroup

Implements a polymorphic file-detection pattern that supports multiple
data source types (S3, Azure Blob, SFTP) through a unified interface.

Demonstrates:
- TaskGroup-based sensor orchestration
- BranchPythonOperator for conditional sensing vs. config-provided paths
- Cloud-agnostic file detection (KEY_MATCH, PATTERN_MATCH, NO_OP)
- XCom distribution of discovered file paths to downstream tasks
- Configurable poke intervals and timeouts per source type
"""
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional

from airflow.decorators import task
from airflow.operators.python import BranchPythonOperator
from airflow.utils.task_group import TaskGroup

from common.constants import DataSourceType


class MatchType(str, Enum):
    """How to detect the source file."""
    KEY_MATCH = "key_match"          # Exact key/path match
    PATTERN_MATCH = "pattern_match"  # Glob/prefix pattern
    NO_OP = "no_op"                  # Skip sensing, use config path


@dataclass
class SensorConfig:
    """
    Configuration for a single data source sensor.

    Attributes:
        source_type: Cloud/protocol type (S3, Azure, SFTP, etc.)
        match_type: How to detect files (exact, pattern, skip)
        source_conn_id: Airflow connection for the source system
        source_bucket: Bucket/container/remote path
        source_key: File key or glob pattern
        poke_interval: Seconds between sensor checks
        timeout: Max seconds to wait before failing
        destination_key: Where to copy the file after detection
    """
    source_type: DataSourceType = DataSourceType.AWS
    match_type: MatchType = MatchType.KEY_MATCH
    source_conn_id: str = ""
    source_bucket: str = ""
    source_key: str = ""
    poke_interval: int = 300
    timeout: int = 3600
    destination_key: str = ""
    destination_raw_key: str = ""


def build_sense_or_config_task_group(
    config: SensorConfig,
    group_id: str = "sense_source",
    dag=None,
) -> TaskGroup:
    """
    Creates a TaskGroup that either:
    1. Senses a file in cloud storage and copies it to staging, or
    2. Uses a pre-configured path (NO_OP) and skips sensing.

    Returns a TaskGroup containing:
    - branch_task: decides sense vs. config
    - sensor_task: cloud-specific sensor (if sensing)
    - copy_task: copies detected file to staging
    - xcom_task: pushes resolved paths to XCom
    """
    with TaskGroup(group_id=group_id, dag=dag) as tg:

        @task.branch(task_id="branch_sense_or_config")
        def branch_decision(**context):
            if config.match_type == MatchType.NO_OP:
                return f"{group_id}.push_xcom_paths"
            return f"{group_id}.sense_file"

        branch = branch_decision()

        # --- Sensor task (cloud-specific) ---
        if config.source_type == DataSourceType.AWS:
            from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

            sensor = S3KeySensor(
                task_id="sense_file",
                bucket_key=config.source_key,
                bucket_name=config.source_bucket,
                aws_conn_id=config.source_conn_id,
                poke_interval=config.poke_interval,
                timeout=config.timeout,
                wildcard_match=(config.match_type == MatchType.PATTERN_MATCH),
            )

        elif config.source_type == DataSourceType.AZURE:
            from airflow.providers.microsoft.azure.sensors.wasb import WasbBlobSensor

            sensor = WasbBlobSensor(
                task_id="sense_file",
                container_name=config.source_bucket,
                blob_name=config.source_key,
                wasb_conn_id=config.source_conn_id,
                poke_interval=config.poke_interval,
                timeout=config.timeout,
            )

        elif config.source_type == DataSourceType.SFTP:
            from airflow.providers.sftp.sensors.sftp import SFTPSensor

            sensor = SFTPSensor(
                task_id="sense_file",
                path=config.source_key,
                sftp_conn_id=config.source_conn_id,
                poke_interval=config.poke_interval,
                timeout=config.timeout,
            )

        @task(task_id="push_xcom_paths", trigger_rule="none_failed_min_one_success")
        def push_paths(**context):
            """Push resolved source/destination paths to XCom for downstream tasks."""
            return {
                "source_key": config.source_key,
                "destination_key": config.destination_key,
                "destination_raw_key": config.destination_raw_key,
            }

        xcom_task = push_paths()

        # Wire dependencies
        branch >> sensor >> xcom_task
        branch >> xcom_task  # NO_OP path skips sensor

    return tg
