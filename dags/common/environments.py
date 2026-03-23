"""
Multi-cloud credential and environment setup utilities.

Demonstrates:
- Cloud-agnostic credential injection for Kubernetes pods
- Support for AWS (IAM / access key), Azure (SAS / client credentials),
  Snowflake (password / RSA keypair), Slack, and monitoring services
- Image pull secret management for container registries
"""
import json
import os
from typing import Dict, List, Optional

from airflow.hooks.base import BaseHook
from airflow.models import Variable

from common.defaults import AIRFLOW_CLOUD, IS_LOCAL_DEV


def set_aws_creds(conn_id: str = "aws_default") -> Dict[str, str]:
    """
    Inject AWS credentials into environment.
    Supports IAM role assumption or static access key/secret.

    Returns dict suitable for KubernetesPodOperator env_vars.
    """
    connection = BaseHook.get_connection(conn_id)
    extras = json.loads(connection.extra or "{}")

    env = {}
    if extras.get("role_arn"):
        env["AWS_ROLE_ARN"] = extras["role_arn"]
        env["AWS_WEB_IDENTITY_TOKEN_FILE"] = extras.get(
            "token_file", "/var/run/secrets/eks.amazonaws.com/token"
        )
    else:
        env["AWS_ACCESS_KEY_ID"] = connection.login or ""
        env["AWS_SECRET_ACCESS_KEY"] = connection.password or ""
        if extras.get("region"):
            env["AWS_DEFAULT_REGION"] = extras["region"]

    return env


def set_azure_creds(conn_id: str = "azure_default") -> Dict[str, str]:
    """
    Inject Azure credentials into environment.
    Supports SAS token or service principal (client_id + client_secret).
    """
    connection = BaseHook.get_connection(conn_id)
    extras = json.loads(connection.extra or "{}")

    env = {}
    if extras.get("sas_token"):
        env["AZURE_SAS_TOKEN"] = extras["sas_token"]
    else:
        env["AZURE_CLIENT_ID"] = extras.get("client_id", "")
        env["AZURE_CLIENT_SECRET"] = extras.get("client_secret", "")
        env["AZURE_TENANT_ID"] = extras.get("tenant_id", "")

    env["AZURE_STORAGE_ACCOUNT"] = extras.get("storage_account", "")
    env["AZURE_CONTAINER_NAME"] = extras.get("container_name", "")
    return env


def set_snowflake_creds(conn_id: str = "snowflake_default") -> Dict[str, str]:
    """
    Inject Snowflake credentials.
    Supports password auth or RSA keypair authentication.
    """
    connection = BaseHook.get_connection(conn_id)
    extras = json.loads(connection.extra or "{}")

    env = {
        "SNOWFLAKE_ACCOUNT": extras.get("account", ""),
        "SNOWFLAKE_USER": connection.login or "",
        "SNOWFLAKE_WAREHOUSE": extras.get("warehouse", ""),
        "SNOWFLAKE_DATABASE": extras.get("database", ""),
        "SNOWFLAKE_SCHEMA": extras.get("schema", ""),
        "SNOWFLAKE_ROLE": extras.get("role", ""),
    }

    # RSA keypair authentication (preferred in production)
    if extras.get("private_key_content"):
        env["SNOWFLAKE_PRIVATE_KEY"] = extras["private_key_content"]
        env["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"] = extras.get("private_key_passphrase", "")
    else:
        env["SNOWFLAKE_PASSWORD"] = connection.password or ""

    return env


def set_slack_creds(conn_id: str = "slack_default") -> Dict[str, str]:
    """Inject Slack bot token for alert notifications."""
    connection = BaseHook.get_connection(conn_id)
    return {"SLACK_BOT_TOKEN": connection.password or ""}


def set_monitoring_creds(service: str = "datadog") -> Dict[str, str]:
    """Inject monitoring service credentials (Datadog, Monte Carlo, etc.)."""
    conn_id = f"{service}_default"
    connection = BaseHook.get_connection(conn_id)
    extras = json.loads(connection.extra or "{}")
    return {
        f"{service.upper()}_API_KEY": extras.get("api_key", ""),
        f"{service.upper()}_APP_KEY": extras.get("app_key", ""),
    }


def get_image_pull_secrets(registries: Optional[List[str]] = None) -> List[dict]:
    """
    Build Kubernetes imagePullSecrets for container registries.
    Reads available registries from Airflow Variable.
    """
    if IS_LOCAL_DEV:
        return []

    available = json.loads(
        Variable.get("available_registries", default_var='["default-registry"]')
    )
    secrets = []
    for registry in (registries or available):
        secrets.append({"name": f"{registry}-pull-secret"})
    return secrets


def get_proxy_env() -> Dict[str, str]:
    """
    Return HTTP/HTTPS proxy environment variables for pods
    running inside a corporate network.
    """
    proxy_host = Variable.get("proxy_host", default_var="")
    if not proxy_host:
        return {}
    return {
        "HTTP_PROXY": f"http://{proxy_host}",
        "HTTPS_PROXY": f"http://{proxy_host}",
        "NO_PROXY": "localhost,127.0.0.1,.internal",
    }
