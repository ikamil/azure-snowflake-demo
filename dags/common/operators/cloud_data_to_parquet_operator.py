"""
Operator: Cloud Data → Cloud Parquet

Reads raw files (CSV, Excel, JSON) from cloud storage (S3 or Azure Blob),
applies pluggable normalization, and writes Parquet to a destination path.

Demonstrates:
- Multi-cloud abstraction (S3 / Azure Blob via unified handler interface)
- Pluggable normalizer pattern for format-specific transformations
- PyArrow-based Parquet serialization with configurable compression
- XCom-driven source/destination path resolution
"""
from typing import Optional, Type

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from common.constants import Cloud, FileFormat
from common.defaults import AIRFLOW_CLOUD


class CloudDataToCloudParquetOperator(BaseOperator):
    """
    Ingests a raw data file from cloud storage, normalizes it,
    and writes a Parquet file to the configured destination.

    Supports: CSV, JSON, Excel → Parquet
    Backends: AWS S3, Azure Blob Storage
    """

    template_fields = ("source_key", "destination_key", "source_bucket", "destination_bucket")

    @apply_defaults
    def __init__(
        self,
        source_key: str,
        destination_key: str,
        source_bucket: str = "",
        destination_bucket: str = "",
        source_conn_id: str = "cloud_storage_default",
        destination_conn_id: str = "cloud_storage_default",
        file_format: str = FileFormat.CSV,
        normalizer_class: Optional[Type] = None,
        normalizer_kwargs: Optional[dict] = None,
        compression: str = "snappy",
        cloud: str = AIRFLOW_CLOUD,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.source_key = source_key
        self.destination_key = destination_key
        self.source_bucket = source_bucket
        self.destination_bucket = destination_bucket
        self.source_conn_id = source_conn_id
        self.destination_conn_id = destination_conn_id
        self.file_format = file_format
        self.normalizer_class = normalizer_class
        self.normalizer_kwargs = normalizer_kwargs or {}
        self.compression = compression
        self.cloud = cloud

    def execute(self, context):
        # 1. Resolve source key (may come from upstream XCom)
        source_key = self._resolve_xcom_key(context, self.source_key)

        # 2. Read raw data from cloud storage
        handler = self._get_handler(self.source_conn_id, self.source_bucket)
        raw_bytes = handler.read(source_key)

        # 3. Parse into DataFrame based on file format
        import pandas as pd
        import io

        if self.file_format == FileFormat.CSV:
            df = pd.read_csv(io.BytesIO(raw_bytes))
        elif self.file_format == FileFormat.JSON:
            df = pd.read_json(io.BytesIO(raw_bytes))
        elif self.file_format == FileFormat.EXCEL:
            df = pd.read_excel(io.BytesIO(raw_bytes))
        else:
            raise ValueError(f"Unsupported format: {self.file_format}")

        self.log.info(f"Read {len(df)} rows from {source_key}")

        # 4. Apply normalizer (column rename, type coerce, null handling, etc.)
        if self.normalizer_class:
            normalizer = self.normalizer_class(**self.normalizer_kwargs)
            df = normalizer.normalize(df)
            self.log.info(f"Normalized to {len(df)} rows, {len(df.columns)} columns")

        # 5. Write Parquet to destination
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.Table.from_pandas(df)
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression=self.compression)
        buffer.seek(0)

        dest_handler = self._get_handler(self.destination_conn_id, self.destination_bucket)
        dest_handler.write(self.destination_key, buffer.getvalue())

        self.log.info(f"Wrote Parquet to {self.destination_key}")
        return self.destination_key

    def _get_handler(self, conn_id: str, bucket: str):
        """Return cloud-specific file handler (S3 or Azure Blob)."""
        if self.cloud == Cloud.AWS:
            from common.handlers.s3_handler import S3FileHandler
            return S3FileHandler(conn_id=conn_id, bucket=bucket)
        else:
            from common.handlers.blob_handler import BlobFileHandler
            return BlobFileHandler(conn_id=conn_id, container=bucket)

    @staticmethod
    def _resolve_xcom_key(context, key: str) -> str:
        """If key references an XCom, pull it from the task instance."""
        if key.startswith("xcom://"):
            task_id = key.split("//")[1]
            return context["task_instance"].xcom_pull(task_ids=task_id)
        return key
