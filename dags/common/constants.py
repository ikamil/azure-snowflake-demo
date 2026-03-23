"""
Centralized constants, enumerations, and configuration values
used across all DAGs in the platform.

Demonstrates:
- Provider/source enums for multi-vendor data lake organization
- Data source type abstraction for multi-cloud pipelines
- Pool management for Airflow resource control
- Standardized scheduling intervals
- Task naming conventions
"""
from enum import Enum


# ---------------------------------------------------------------------------
# Cloud & Environment
# ---------------------------------------------------------------------------
class Cloud(str, Enum):
    AWS = "aws"
    AZURE = "azure"
    LOCAL = "local"


class Environment(str, Enum):
    DEV = "dev"
    TEST = "test"
    STAGING = "staging"
    PROD = "prod"


# ---------------------------------------------------------------------------
# Data Source Types — each ingestion pattern maps to one of these
# ---------------------------------------------------------------------------
class DataSourceType(str, Enum):
    AWS = "aws"
    AZURE = "azure"
    FTPS = "ftps"
    SFTP = "sftp"
    POSTGRES = "postgres"
    TERADATA = "teradata"
    API = "api"
    CUSTOMIZED = "customized"
    SHAREPOINT = "sharepoint"
    SNOWFLAKE = "snowflake"


# ---------------------------------------------------------------------------
# Provider Enum — one entry per external data vendor / retailer
# Used as path prefixes in the data lake: s3://<bucket>/<provider>/...
# ---------------------------------------------------------------------------
class Provider(str, Enum):
    RETAILER_ALPHA = "retailer_alpha"
    RETAILER_BETA = "retailer_beta"
    RETAILER_GAMMA = "retailer_gamma"
    MARKETPLACE_A = "marketplace_a"
    MARKETPLACE_B = "marketplace_b"
    GROCERY_CHAIN_1 = "grocery_chain_1"
    GROCERY_CHAIN_2 = "grocery_chain_2"
    DELIVERY_SERVICE = "delivery_service"
    WHOLESALE_CLUB = "wholesale_club"
    ANALYTICS_VENDOR = "analytics_vendor"
    AD_PLATFORM = "ad_platform"
    ERP_SYSTEM = "erp_system"


# ---------------------------------------------------------------------------
# Source System — groups related providers into logical systems
# ---------------------------------------------------------------------------
class SourceSystem(str, Enum):
    MARKETPLACE = "marketplace"
    RETAILER = "retailer"
    ANALYTICS = "analytics"
    ADVERTISING = "advertising"
    SUPPLY_CHAIN = "supply_chain"
    ERP = "erp"


# ---------------------------------------------------------------------------
# Airflow Pools — throttle concurrency per resource / vendor
# ---------------------------------------------------------------------------
class Pools(str, Enum):
    DEFAULT = "default_pool"
    VENDOR_API = "vendor_api_pool"
    SCRAPER = "scraper_pool"
    DATAVAULT_LOAD = "datavault_load_pool"
    DBT_BUILD = "dbt_build_pool"
    SNOWFLAKE_QUERY = "snowflake_query_pool"
    SFTP_TRANSFER = "sftp_transfer_pool"
    MARKETPLACE_SCRAPER = "marketplace_scraper_pool"
    ANALYTICS_SCRAPER = "analytics_scraper_pool"


# ---------------------------------------------------------------------------
# Standard Cron Schedules
# ---------------------------------------------------------------------------
class DAGInterval(str, Enum):
    START_OF_DAY = "0 0 * * *"
    TOP_OF_HOUR = "0 * * * *"
    EVERY_5_MINUTES = "*/5 * * * *"
    EVERY_4_HOURS = "0 */4 * * *"
    EVERY_6_HOURS = "0 */6 * * *"
    WEEKLY_MONDAY = "0 0 * * 1"
    MONTHLY_FIRST = "0 0 1 * *"


# ---------------------------------------------------------------------------
# File format constants
# ---------------------------------------------------------------------------
class FileFormat(str, Enum):
    CSV = "csv"
    JSON = "json"
    PARQUET = "parquet"
    EXCEL = "xlsx"
    AVRO = "avro"
    DELTA = "delta"
    XML = "xml"


# ---------------------------------------------------------------------------
# Standardized Task Naming (prefix conventions)
# ---------------------------------------------------------------------------
class Tasks:
    """Naming prefixes for consistent task IDs across all DAGs."""
    SENSE = "sense_"
    EXTRACT = "extract_"
    NORMALIZE = "normalize_"
    VALIDATE = "validate_"
    LOAD = "load_"
    TRANSFORM = "transform_"
    EXPORT = "export_"
    NOTIFY = "notify_"
    TO_CSV = "to_csv_"
    TO_PARQUET = "to_parquet_"
    MAP = "map_"
    ENRICH = "enrich_"
    MERGE = "merge_"
    SEND_EMAIL = "send_email_"
    LIST_FILES = "list_"


# ---------------------------------------------------------------------------
# Slack / Alert Tags (environment-aware channel routing)
# ---------------------------------------------------------------------------
class SlackTags:
    RETAIL_ALERTS = "alerts-data-team"
    SUPPLY_CHAIN_ALERTS = "sc-data-alerts"
    PRODUCT_CATALOG_ALERTS = "product-catalog-alerts"


class DagTags(str, Enum):
    RETAIL = "retail"
    SUPPLY_CHAIN = "supply_chain"
    DEMAND_ENGINEERING = "demand_engineering"
    PRODUCT_CATALOG = "product_catalog"
    INTERNATIONAL = "international"
    PLATFORM = "platform"
    ANALYTICS = "analytics"
