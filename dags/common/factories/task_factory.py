"""
Task Factory — reusable factory functions for common operator patterns.

Demonstrates:
- Factory pattern for standardized task creation
- DataVault loading with static and dynamic task mapping
- JSON merge preprocessing tasks
- Parquet conversion tasks with normalizer injection
- KubernetesPodOperator task templates
- XComArg-based dynamic task expansion
"""
import re
from typing import Dict, List, Optional, Type, Union

from airflow.models import BaseOperator
from airflow.utils.task_group import TaskGroup


def to_parquet_task(
    task_id: str,
    source_key: str,
    destination_key: str,
    source_bucket: str = "",
    destination_bucket: str = "",
    normalizer_class: Optional[Type] = None,
    normalizer_kwargs: Optional[dict] = None,
    file_format: str = "csv",
    **kwargs,
) -> BaseOperator:
    """
    Factory: creates a CloudDataToCloudParquetOperator.
    Shorthand for the most common ingestion pattern.
    """
    from common.operators.cloud_data_to_parquet_operator import (
        CloudDataToCloudParquetOperator,
    )

    return CloudDataToCloudParquetOperator(
        task_id=task_id,
        source_key=source_key,
        destination_key=destination_key,
        source_bucket=source_bucket,
        destination_bucket=destination_bucket,
        normalizer_class=normalizer_class,
        normalizer_kwargs=normalizer_kwargs,
        file_format=file_format,
        **kwargs,
    )


def datavault_load_task(
    task_id: str,
    config: str,
    stage_path: str = "",
    rec_src: str = "",
    dynamic_task_mapping: bool = False,
    **kwargs,
) -> Union[BaseOperator, TaskGroup]:
    """
    Factory: creates Data Vault loading task(s).

    When dynamic_task_mapping=True, returns a TaskGroup that
    expands into one task per DV entity (hub, link, satellite)
    using XComArg for parallel execution.

    When dynamic_task_mapping=False, returns a single operator
    that loads all entities sequentially.
    """
    from common.operators.datavault_operator import DataVaultOperator

    if not dynamic_task_mapping:
        return DataVaultOperator(
            task_id=task_id,
            config=config,
            stage_path=stage_path,
            rec_src=rec_src,
            **kwargs,
        )

    # Dynamic: create TaskGroup with one task per entity
    with TaskGroup(group_id=task_id) as tg:
        # Parse config to discover entities
        entities = _parse_dv_config_entities(config)

        for entity_name, entity_sql in entities.items():
            # Extract target table name from SQL
            table_name = _extract_table_name(entity_sql)
            DataVaultOperator(
                task_id=f"load_{table_name}",
                config=config,
                stage_path=stage_path,
                rec_src=rec_src,
                entity_filter=entity_name,
                **kwargs,
            )

    return tg


def merge_json_task(
    task_id: str,
    source_prefix: str,
    destination_key: str,
    bucket: str = "",
    **kwargs,
) -> BaseOperator:
    """
    Factory: merges multiple JSON files from a prefix into a single file.
    Used after API pagination to consolidate responses.
    """
    from common.operators.cloud_data_to_parquet_operator import (
        CloudDataToCloudParquetOperator,
    )

    return CloudDataToCloudParquetOperator(
        task_id=task_id,
        source_key=source_prefix,
        destination_key=destination_key,
        source_bucket=bucket,
        destination_bucket=bucket,
        file_format="json",
        **kwargs,
    )


def k8s_pod_task(
    task_id: str,
    image: str,
    commands: List[str],
    arguments: Optional[List[str]] = None,
    env_vars: Optional[Dict] = None,
    memory_limit: str = "4Gi",
    cpu_limit: str = "1000m",
    **kwargs,
) -> BaseOperator:
    """
    Factory: creates a KubernetesPodOperator with standard resource config.
    Wraps boilerplate for image, resources, and pod lifecycle.
    """
    from common.kubernetes.verbose_pod_operator import VerboseKubernetesPodOperator
    from common.defaults import docker_image

    return VerboseKubernetesPodOperator(
        task_id=task_id,
        image=image,
        cmds=commands,
        arguments=arguments or [],
        env_vars=env_vars or {},
        container_resources={
            "requests": {"memory": "2Gi", "cpu": "500m"},
            "limits": {"memory": memory_limit, "cpu": cpu_limit},
        },
        get_logs=True,
        is_delete_operator_pod=True,
        **kwargs,
    )


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------
def _parse_dv_config_entities(config_path: str) -> Dict[str, str]:
    """Parse YAML DV config to extract entity definitions."""
    # Simplified — real implementation reads YAML and returns entity map
    return {}


def _extract_table_name(sql: str) -> str:
    """Extract target table name from MERGE INTO or INSERT INTO SQL."""
    match = re.search(r"(?:MERGE INTO|INSERT INTO)\s+(\S+)", sql, re.IGNORECASE)
    return match.group(1).split(".")[-1].lower() if match else "unknown"
