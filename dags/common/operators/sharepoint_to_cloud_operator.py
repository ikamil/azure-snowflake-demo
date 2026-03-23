"""
Operator: SharePoint → Cloud Storage

Downloads files from SharePoint Online (OneDrive/SharePoint document
libraries) and uploads them to cloud storage (S3 or Azure Blob).

Demonstrates:
- SharePoint Graph API integration via custom hook
- File discovery by ID or path
- Polymorphic cloud backend (S3 / Azure Blob)
- Integration with SharePointSensor for event-driven ingestion
"""
from typing import Optional

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from common.defaults import AIRFLOW_CLOUD
from common.constants import Cloud


class SharePointToCloudOperator(BaseOperator):
    """
    Downloads a file from SharePoint and uploads to S3 or Azure Blob.

    Can receive file metadata from an upstream SharePointSensor
    via XCom (DriveItem JSON), or be configured with a direct file path.
    """

    template_fields = ("sharepoint_path", "destination_key", "destination_bucket")

    @apply_defaults
    def __init__(
        self,
        sharepoint_conn_id: str = "sharepoint_default",
        sharepoint_path: Optional[str] = None,
        sharepoint_file_id: Optional[str] = None,
        destination_key: str = "",
        destination_bucket: str = "",
        cloud_conn_id: str = "cloud_storage_default",
        cloud: str = AIRFLOW_CLOUD,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.sharepoint_conn_id = sharepoint_conn_id
        self.sharepoint_path = sharepoint_path
        self.sharepoint_file_id = sharepoint_file_id
        self.destination_key = destination_key
        self.destination_bucket = destination_bucket
        self.cloud_conn_id = cloud_conn_id
        self.cloud = cloud

    def execute(self, context):
        from common.hooks.sharepoint_hook import SharePointHook

        sp_hook = SharePointHook(conn_id=self.sharepoint_conn_id)

        # Download file from SharePoint
        if self.sharepoint_file_id:
            file_bytes, filename = sp_hook.download_by_id(self.sharepoint_file_id)
        elif self.sharepoint_path:
            file_bytes, filename = sp_hook.download_by_path(self.sharepoint_path)
        else:
            # Check for upstream sensor XCom
            drive_item = context["task_instance"].xcom_pull(task_ids="sense_sharepoint")
            file_bytes, filename = sp_hook.download_by_id(drive_item["id"])

        self.log.info(f"Downloaded '{filename}' ({len(file_bytes)} bytes) from SharePoint")

        # Upload to cloud storage
        dest_key = self.destination_key or f"sharepoint/{filename}"

        if self.cloud == Cloud.AWS:
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook

            s3 = S3Hook(aws_conn_id=self.cloud_conn_id)
            s3.load_bytes(
                file_bytes, key=dest_key, bucket_name=self.destination_bucket, replace=True
            )
        else:
            from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

            wasb = WasbHook(wasb_conn_id=self.cloud_conn_id)
            wasb.load_bytes(
                file_bytes, container_name=self.destination_bucket, blob_name=dest_key
            )

        self.log.info(f"Uploaded to {self.cloud}://{self.destination_bucket}/{dest_key}")
        return dest_key
