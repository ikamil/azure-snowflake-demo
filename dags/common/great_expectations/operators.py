"""
Great Expectations integration operators for data quality validation.

Demonstrates:
- Inline data quality checks within Airflow pipelines
- Multi-cloud data source support (S3, Azure Blob, Snowflake)
- Hard-fail mode: halt pipeline on validation failure
- Slack notification on validation results
- Expectation suite configuration per operator
- Evaluation parameter injection for runtime thresholds
"""
import json
import logging
from typing import Dict, List, Optional

from airflow.exceptions import AirflowFailException
from airflow.models import BaseOperator, Variable
from airflow.utils.decorators import apply_defaults

from common.defaults import AIRFLOW_CLOUD
from common.constants import Cloud

log = logging.getLogger(__name__)


class DataQualityOperator(BaseOperator):
    """
    Runs a Great Expectations validation checkpoint against data
    stored in cloud storage or a database.

    Features:
    - Reads data from S3, Azure Blob, or Snowflake
    - Applies an expectation suite (column types, nulls, ranges, etc.)
    - Hard-fail mode raises AirflowFailException to halt the DAG
    - Sends Slack notification with validation summary
    - Supports evaluation parameters for dynamic thresholds
    """

    template_fields = ("data_path", "expectation_suite_name")

    @apply_defaults
    def __init__(
        self,
        expectation_suite_name: str,
        data_path: str = "",
        data_conn_id: str = "cloud_storage_default",
        data_source: str = "cloud",  # "cloud" or "snowflake"
        snowflake_query: Optional[str] = None,
        hard_fail: bool = True,
        slack_channel: str = "",
        evaluation_parameters: Optional[Dict] = None,
        ge_root_dir: str = "/opt/airflow/dags/common/great_expectations",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.expectation_suite_name = expectation_suite_name
        self.data_path = data_path
        self.data_conn_id = data_conn_id
        self.data_source = data_source
        self.snowflake_query = snowflake_query
        self.hard_fail = hard_fail
        self.slack_channel = slack_channel
        self.evaluation_parameters = evaluation_parameters or {}
        self.ge_root_dir = ge_root_dir

    def execute(self, context):
        import great_expectations as gx

        # 1. Initialize Great Expectations context
        ge_context = gx.get_context(context_root_dir=self.ge_root_dir)

        # 2. Load the expectation suite
        suite = ge_context.get_expectation_suite(self.expectation_suite_name)

        # 3. Build batch request based on data source
        if self.data_source == "snowflake":
            batch = self._build_snowflake_batch(ge_context)
        else:
            batch = self._build_cloud_batch(ge_context)

        # 4. Run validation
        results = ge_context.run_validation_operator(
            "action_list_operator",
            assets_to_validate=[batch],
            evaluation_parameters=self.evaluation_parameters,
        )

        # 5. Check results
        success = results["success"]
        stats = results.get("statistics", {})

        log.info(
            f"Validation {'PASSED' if success else 'FAILED'}: "
            f"{stats.get('successful_expectations', 0)}/{stats.get('evaluated_expectations', 0)} "
            f"expectations passed"
        )

        # 6. Notify Slack
        if self.slack_channel:
            self._send_slack_notification(success, stats)

        # 7. Hard-fail if configured
        if not success and self.hard_fail:
            raise AirflowFailException(
                f"Data quality check failed for suite '{self.expectation_suite_name}'. "
                f"Failed expectations: {stats.get('unsuccessful_expectations', 0)}"
            )

        return {"success": success, "statistics": stats}

    def _build_cloud_batch(self, ge_context):
        """Build a GE batch from cloud storage (S3 or Azure)."""
        if AIRFLOW_CLOUD == Cloud.AWS:
            datasource_name = "s3_datasource"
        else:
            datasource_name = "azure_blob_datasource"

        datasource = ge_context.get_datasource(datasource_name)
        return datasource.get_batch({"path": self.data_path})

    def _build_snowflake_batch(self, ge_context):
        """Build a GE batch from a Snowflake query."""
        datasource = ge_context.get_datasource("snowflake_datasource")
        return datasource.get_batch({"query": self.snowflake_query})

    def _send_slack_notification(self, success: bool, stats: dict) -> None:
        """Send validation results to Slack channel."""
        emoji = ":white_check_mark:" if success else ":x:"
        message = (
            f"{emoji} *Data Quality: {self.expectation_suite_name}*\n"
            f"Status: {'PASSED' if success else 'FAILED'}\n"
            f"Passed: {stats.get('successful_expectations', 0)} / "
            f"{stats.get('evaluated_expectations', 0)}"
        )
        # Send via Slack hook...
        log.info(f"Slack notification: {message}")
