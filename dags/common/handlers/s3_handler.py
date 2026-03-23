"""
S3 File Handler — abstraction for S3 read/write operations.

Demonstrates:
- Unified file handler interface for cloud storage
- S3Hook wrapper for consistent bucket/key operations
- Stream-based file operations for memory efficiency
- Used by operators as a pluggable storage backend
"""
from typing import Optional

from airflow.providers.amazon.aws.hooks.s3 import S3Hook


class S3FileHandler:
    """
    Abstraction over S3 operations (read, write, list, delete).
    Provides a consistent interface used by operators that need
    cloud-agnostic file access.
    """

    def __init__(self, conn_id: str = "s3_default", bucket: str = ""):
        self.conn_id = conn_id
        self.bucket = bucket
        self._hook = None

    @property
    def hook(self) -> S3Hook:
        if self._hook is None:
            self._hook = S3Hook(aws_conn_id=self.conn_id)
        return self._hook

    def read(self, key: str, bucket: Optional[str] = None) -> bytes:
        """Read file content as bytes from S3."""
        obj = self.hook.get_key(key, bucket_name=bucket or self.bucket)
        return obj.get()["Body"].read()

    def write(self, key: str, data: bytes, bucket: Optional[str] = None) -> None:
        """Write bytes to S3."""
        self.hook.load_bytes(
            data, key=key, bucket_name=bucket or self.bucket, replace=True
        )

    def list_keys(self, prefix: str, bucket: Optional[str] = None) -> list:
        """List keys under a prefix."""
        return self.hook.list_keys(
            bucket_name=bucket or self.bucket, prefix=prefix
        ) or []

    def exists(self, key: str, bucket: Optional[str] = None) -> bool:
        """Check if a key exists in S3."""
        return self.hook.check_for_key(key, bucket_name=bucket or self.bucket)
