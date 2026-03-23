"""
Custom DBT Operator running dbt commands in Kubernetes pods.

Demonstrates:
- Extending KubernetesPodOperator for dbt execution
- Docker image management with configurable registry/tag
- Snowflake target configuration via Airflow Variables
- RSA keypair authentication for Snowflake
- Model selection and variable passing
- Node affinity rules for multi-cloud clusters
- Integration with model change tracking (SQS / Azure Queue)
"""
import json
import os
from typing import Dict, List, Optional

from airflow.models import Variable

from common.defaults import AIRFLOW_CLOUD, AIRFLOW_ENV, IS_PROD, docker_image
from common.constants import Cloud, Environment
from common.kubernetes.verbose_pod_operator import VerboseKubernetesPodOperator


# ---------------------------------------------------------------------------
# DBT Configuration Constants
# ---------------------------------------------------------------------------
DBT_IMAGE_TAG = "{{ var.value.get('dbt_image_tag', 'latest') }}"
DBT_IMAGE_NAME = "sample-dbt-project"

# Database naming convention: PROJECT_<ENV>_<PURPOSE>
_ENV_MAP = {
    Environment.DEV: "DEV",
    Environment.TEST: "TEST",
    Environment.STAGING: "STAGING",
    Environment.PROD: "PROD",
}

DBT_NAMESPACE = _ENV_MAP.get(AIRFLOW_ENV, "DEV")
_CLOUD_SUFFIX = "_AZURE" if AIRFLOW_CLOUD == Cloud.AZURE else ""
DBT_DATABASE = f"PROJECT_{DBT_NAMESPACE}{_CLOUD_SUFFIX}_ANALYTICS"
DBT_BV_DATABASE = f"PROJECT_{DBT_NAMESPACE}_BUSINESS_VAULT"
DBT_WAREHOUSE = f"PROJECT_{DBT_NAMESPACE}_ANALYTICS_WH"


class DbtOperator(VerboseKubernetesPodOperator):
    """
    Executes dbt commands inside a Kubernetes pod with full
    Snowflake credential injection and model change tracking.

    Features:
    - Runs: dbt run, dbt test, dbt build, dbt docs generate
    - Model selection: --select tag:daily, --select model_name
    - Variables: --vars '{"date": "2024-01-01"}'
    - Change tracking: notifies SQS/Azure Queue of modified models
    - Warehouse override per operator instance
    """

    template_fields = ("dbt_command", "dbt_select", "dbt_vars")

    def __init__(
        self,
        dbt_command: str = "run",
        dbt_select: Optional[str] = None,
        dbt_vars: Optional[Dict] = None,
        dbt_target: str = "prod",
        warehouse_override: Optional[str] = None,
        track_model_changes: bool = False,
        image_name: str = DBT_IMAGE_NAME,
        image_tag: str = DBT_IMAGE_TAG,
        **kwargs,
    ):
        self.dbt_command = dbt_command
        self.dbt_select = dbt_select
        self.dbt_vars = dbt_vars or {}
        self.dbt_target = dbt_target
        self.warehouse_override = warehouse_override
        self.track_model_changes = track_model_changes

        # Build the dbt CLI command
        cmd = self._build_dbt_command()

        # Configure Kubernetes pod
        image = docker_image(image_name, image_tag)
        env_vars = self._build_env_vars()
        affinity = self._build_affinity()

        super().__init__(
            image=image,
            cmds=["bash", "-c"],
            arguments=[cmd],
            env_vars=env_vars,
            affinity=affinity,
            namespace=Variable.get("kubernetes_namespace", default_var="default"),
            service_account_name="airflow",
            get_logs=True,
            is_delete_operator_pod=True,
            **kwargs,
        )

    def _build_dbt_command(self) -> str:
        """Construct the dbt CLI command string."""
        parts = [f"dbt {self.dbt_command}"]

        if self.dbt_select:
            parts.append(f"--select {self.dbt_select}")

        if self.dbt_vars:
            vars_json = json.dumps(self.dbt_vars)
            parts.append(f"--vars '{vars_json}'")

        parts.append(f"--target {self.dbt_target}")
        return " ".join(parts)

    def _build_env_vars(self) -> Dict[str, str]:
        """Build environment variables for Snowflake and dbt configuration."""
        env = {
            "DBT_DATABASE": DBT_DATABASE,
            "DBT_WAREHOUSE": self.warehouse_override or DBT_WAREHOUSE,
            "DBT_SCHEMA": "ANALYTICS",
            "DBT_BV_DATABASE": DBT_BV_DATABASE,
            "SNOWFLAKE_ACCOUNT": Variable.get("snowflake_account", default_var=""),
            "SNOWFLAKE_USER": Variable.get("dbt_snowflake_user", default_var=""),
            "SNOWFLAKE_ROLE": Variable.get("dbt_snowflake_role", default_var=""),
        }

        # RSA keypair authentication (preferred in production)
        rsa_key = Variable.get("snowflake_rsa_private_key", default_var="")
        if rsa_key:
            env["SNOWFLAKE_PRIVATE_KEY"] = rsa_key
            env["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"] = Variable.get(
                "snowflake_rsa_passphrase", default_var=""
            )
        else:
            env["SNOWFLAKE_PASSWORD"] = Variable.get("dbt_snowflake_password", default_var="")

        return env

    def _build_affinity(self) -> dict:
        """Build node affinity rules for the Kubernetes pod."""
        if AIRFLOW_CLOUD == Cloud.AZURE:
            # Prefer non-spot nodes for dbt (long-running, important)
            return {
                "nodeAffinity": {
                    "preferredDuringSchedulingIgnoredDuringExecution": [
                        {
                            "weight": 100,
                            "preference": {
                                "matchExpressions": [
                                    {
                                        "key": "kubernetes.azure.com/scalesetpriority",
                                        "operator": "NotIn",
                                        "values": ["spot"],
                                    }
                                ]
                            },
                        }
                    ]
                }
            }
        return {}

    def post_execute(self, context, result=None):
        """After dbt execution, optionally track model changes."""
        if self.track_model_changes and self.dbt_select:
            from common.dbt.model_change_tracker import get_tracker

            tracker = get_tracker()
            tracker.capture_model_change(
                model_name=self.dbt_select,
                dag_id=context["dag"].dag_id,
                execution_date=str(context["execution_date"]),
            )
