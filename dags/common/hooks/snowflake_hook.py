"""
Custom Snowflake Hook with automatic query tagging.

Demonstrates:
- Extending the provider SnowflakeHook with business context
- Automatic JSON query tags for cost attribution and audit
- Tags include: environment, cloud, DAG ID, task ID, run ID, owner
- ALTER SESSION SET QUERY_TAG for every connection
"""
import json
import os
from typing import Optional

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


class TaggedSnowflakeHook(SnowflakeHook):
    """
    Wraps the standard SnowflakeHook to automatically set a
    QUERY_TAG on every session. This enables cost attribution,
    debugging, and audit in Snowflake's QUERY_HISTORY view.

    Tag format (JSON):
    {
        "env": "prod",
        "cloud": "azure",
        "release": "v2.3.1",
        "dag_id": "vendor_daily_load",
        "task_id": "load_hub_product",
        "run_id": "scheduled__2024-01-15T00:00:00+00:00",
        "owner": "data_platform"
    }
    """

    def __init__(self, *args, **kwargs):
        self._airflow_context = kwargs.pop("airflow_context", {})
        super().__init__(*args, **kwargs)

    def get_conn(self):
        conn = super().get_conn()
        query_tag = self._build_query_tag()
        if query_tag:
            cursor = conn.cursor()
            tag_json = json.dumps(query_tag).replace("'", "\\'")
            cursor.execute(f"ALTER SESSION SET QUERY_TAG = '{tag_json}'")
            cursor.close()
        return conn

    def _build_query_tag(self) -> dict:
        """Build JSON query tag from Airflow context and environment."""
        tag = {
            "env": os.environ.get("AIRFLOW_ENV", "dev"),
            "cloud": os.environ.get("AIRFLOW_CLOUD", "local"),
            "release": os.environ.get("RELEASE_VERSION", "unknown"),
        }

        ctx = self._airflow_context
        if ctx:
            tag["dag_id"] = ctx.get("dag_id", "")
            tag["task_id"] = ctx.get("task_id", "")
            tag["run_id"] = ctx.get("run_id", "")
            tag["owner"] = ctx.get("owner", "")

        return tag

    @classmethod
    def from_context(cls, context: dict, snowflake_conn_id: str = "snowflake_default"):
        """
        Factory method to create a tagged hook from Airflow task context.

        Usage in an operator:
            hook = TaggedSnowflakeHook.from_context(context)
            hook.run("SELECT 1")
        """
        ti = context.get("task_instance")
        airflow_ctx = {}
        if ti:
            airflow_ctx = {
                "dag_id": ti.dag_id,
                "task_id": ti.task_id,
                "run_id": ti.run_id,
                "owner": ti.task.owner if ti.task else "",
            }
        return cls(
            snowflake_conn_id=snowflake_conn_id,
            airflow_context=airflow_ctx,
        )
