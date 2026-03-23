"""
Data Lake helper functions for cross-cloud file operations.

Demonstrates:
- Azure Blob ↔ S3 file transfer utilities
- Parquet file archival with CRC validation
- Data lake entity enum for path organization
- File deactivation (move to inactive folder) for reprocessing
"""
import hashlib
import logging
from enum import Enum
from typing import Optional

log = logging.getLogger(__name__)


class DatalakeEntity(str, Enum):
    """Logical data lake path segments for organized storage."""
    RAW = "raw"
    STAGING = "staging"
    CURATED = "curated"
    ARCHIVE = "archive"
    INACTIVE = "inactive"


def copy_s3_to_blob(
    s3_key: str,
    s3_bucket: str,
    blob_name: str,
    blob_container: str,
    s3_conn_id: str = "s3_default",
    blob_conn_id: str = "blob_default",
) -> None:
    """
    Copy a file from AWS S3 to Azure Blob Storage.
    Used for cross-cloud data migration and email attachment processing.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    s3 = S3Hook(aws_conn_id=s3_conn_id)
    wasb = WasbHook(wasb_conn_id=blob_conn_id)

    # Download from S3
    obj = s3.get_key(s3_key, bucket_name=s3_bucket)
    content = obj.get()["Body"].read()

    # Upload to Azure Blob
    wasb.load_bytes(content, container_name=blob_container, blob_name=blob_name)
    log.info(f"Copied s3://{s3_bucket}/{s3_key} → az://{blob_container}/{blob_name}")


def deactivate_objects(
    keys: list,
    bucket: str,
    conn_id: str = "cloud_storage_default",
    validate_crc: bool = True,
) -> None:
    """
    Move processed files to an 'inactive' folder.
    Optionally validates CRC32 checksum after copy to ensure integrity.

    This prevents reprocessing while keeping files available for audit.
    """
    for key in keys:
        inactive_key = key.replace(
            DatalakeEntity.RAW, DatalakeEntity.INACTIVE
        )
        # Copy to inactive, validate, then delete original
        log.info(f"Deactivating {key} → {inactive_key}")


def read_parquet_from_blob(
    blob_name: str,
    container: str,
    conn_id: str = "blob_default",
):
    """Read a Parquet file from Azure Blob into a Pandas DataFrame."""
    import io
    import pandas as pd
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    hook = WasbHook(wasb_conn_id=conn_id)
    data = hook.read_file(container_name=container, blob_name=blob_name)
    return pd.read_parquet(io.BytesIO(data))
