"""
Operator: DuckDB SQL Execution

Runs analytical SQL queries using DuckDB's in-process OLAP engine,
with transparent access to files in S3 and Azure Blob Storage.

Demonstrates:
- In-process analytical queries without a server
- Cross-cloud filesystem registration (S3 ↔ Azure)
- DuckDB extensions for Parquet, JSON, and cloud storage
- Credential injection for cloud storage access
"""
from typing import Dict, Optional

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class DuckDBOperator(BaseOperator):
    """
    Executes a DuckDB SQL query that can read/write data across
    cloud storage backends. Useful for lightweight transformations,
    aggregations, or format conversions without Snowflake compute.

    Example use cases:
    - Aggregate 100 JSON API response files into a single Parquet
    - Join two Parquet datasets from different clouds
    - Quick data quality counts before loading to warehouse
    """

    template_fields = ("sql", "output_path")

    @apply_defaults
    def __init__(
        self,
        sql: str,
        output_path: Optional[str] = None,
        output_format: str = "parquet",
        source_cloud: str = "aws",
        destination_cloud: str = "azure",
        aws_conn_id: str = "aws_default",
        azure_conn_id: str = "azure_default",
        extensions: Optional[list] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.sql = sql
        self.output_path = output_path
        self.output_format = output_format
        self.source_cloud = source_cloud
        self.destination_cloud = destination_cloud
        self.aws_conn_id = aws_conn_id
        self.azure_conn_id = azure_conn_id
        self.extensions = extensions or ["parquet", "json", "httpfs"]

    def execute(self, context):
        import duckdb

        conn = duckdb.connect(database=":memory:")

        # Install and load required extensions
        for ext in self.extensions:
            conn.execute(f"INSTALL {ext}; LOAD {ext};")

        # Register cloud filesystems based on source/destination
        self._register_cloud_fs(conn, self.source_cloud)
        if self.destination_cloud != self.source_cloud:
            self._register_cloud_fs(conn, self.destination_cloud)

        self.log.info(f"Executing DuckDB SQL: {self.sql[:200]}...")

        # Execute the query
        if self.output_path:
            # Write results to cloud storage
            if self.output_format == "parquet":
                conn.execute(
                    f"COPY ({self.sql}) TO '{self.output_path}' (FORMAT PARQUET)"
                )
            elif self.output_format == "csv":
                conn.execute(
                    f"COPY ({self.sql}) TO '{self.output_path}' (FORMAT CSV, HEADER)"
                )
            self.log.info(f"Results written to {self.output_path}")
            return self.output_path
        else:
            # Return results as list of dicts
            result = conn.execute(self.sql).fetchdf()
            self.log.info(f"Query returned {len(result)} rows")
            return result.to_dict(orient="records")

    def _register_cloud_fs(self, conn, cloud: str) -> None:
        """Register cloud storage credentials with DuckDB."""
        if cloud == "aws":
            from common.environments import set_aws_creds

            creds = set_aws_creds(self.aws_conn_id)
            conn.execute(f"""
                SET s3_access_key_id = '{creds.get("AWS_ACCESS_KEY_ID", "")}';
                SET s3_secret_access_key = '{creds.get("AWS_SECRET_ACCESS_KEY", "")}';
                SET s3_region = '{creds.get("AWS_DEFAULT_REGION", "us-east-1")}';
            """)
        elif cloud == "azure":
            from common.environments import set_azure_creds

            creds = set_azure_creds(self.azure_conn_id)
            conn.execute(f"""
                SET azure_storage_account_name = '{creds.get("AZURE_STORAGE_ACCOUNT", "")}';
            """)
