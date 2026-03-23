# Azure + Snowflake Data Pipeline Platform

An enterprise-grade Apache Airflow orchestration platform demonstrating advanced data engineering patterns for ingesting, transforming, and serving data across multi-cloud environments (AWS + Azure) into a Snowflake data warehouse.

## Architecture Overview

```
┌────────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                    │
├──────────┬──────────┬──────────┬──────────┬──────────┬─────────────────┤
│  SFTP    │ REST API │ S3 Files │SharePoint│ Email    │ Web Scrapers    │
│  Vendors │ Vendors  │ Drops    │ Reports  │ Triggers │ (K8s Pods)      │
└────┬─────┴────┬─────┴────┬─────┴────┬─────┴────┬─────┴────┬────────────┘
     │          │          │          │          │          │
     ▼          ▼          ▼          ▼          ▼          ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    APACHE AIRFLOW 2.10.x                                │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  SENSOR LAYER                                                    │   │
│  │  SFTPSensor │ S3KeySensor │ WasbBlobSensor │ SharePointSensor    │   │
│  │  SQS Consumer │ ExternalTaskSensor │ TimeSensor                  │   │
│  │                                                                  │   │
│  │  Unified "Sense-or-Config" TaskGroup pattern                     │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  INGESTION LAYER                                                 │   │
│  │  SFTPToBlob │ SharePointToCloud │ SQSToCloud │ API Pagination    │   │
│  │  CloudDataToCloudParquet │ ExportDbToObjectStore                 │   │
│  │  DuckDB cross-cloud │ Delta Lake conversion                      │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  NORMALIZATION LAYER                                             │   │
│  │  CSV/Excel/JSON/Parquet normalizers                              │   │
│  │  Column mapping │ Type coercion │ Null standardization           │   │
│  │  Region-specific transforms (encoding, currency, dates)          │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  VALIDATION LAYER                                                │   │
│  │  Great Expectations integration                                  │   │
│  │  Hard-fail mode │ Slack alerts │ Data docs                       │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  LOADING LAYER — Data Vault 2.0                                  │   │
│  │  Hub tables (business keys) │ Link tables (relationships)        │   │
│  │  Satellite tables (SCD Type 2 attributes)                        │   │
│  │  YAML-driven config │ SHA1 hash keys │ MERGE INTO pattern        │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  TRANSFORMATION LAYER — dbt                                      │   │
│  │  Kubernetes-based dbt execution │ Model change tracking          │   │
│  │  SQS/Azure Queue notifications │ Business Vault models           │   │
│  └─────────────────────────┬────────────────────────────────────────┘   │
│                            ▼                                            │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  NOTIFICATION & MONITORING                                       │   │
│  │  Slack alerts │ Sentry │ Monte Carlo Data │ Datadog              │   │
│  │  SLA miss callbacks │ Team-specific routing │ Email reports      │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                      SNOWFLAKE DATA WAREHOUSE                           │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────────┐   │
│  │  RAW VAULT   │  │ BUSINESS     │  │  ANALYTICS / INFOMART        │   │
│  │  (DV_RAW)    │→ │ VAULT (BV)   │→ │  (dbt-managed views/tables)  │   │
│  │  Hubs, Links │  │ Derived      │  │  Reporting │ Dashboards      │   │
│  │  Satellites  │  │ tables       │  │  API serving layer           │   │
│  └──────────────┘  └──────────────┘  └──────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Technology Stack

| Category | Technologies |
|---|---|
| **Orchestration** | Apache Airflow 2.10.x (Kubernetes executor) |
| **Cloud Platforms** | AWS (S3, SQS, ECR, Lambda) + Azure (Blob Storage, Data Lake, Queues) |
| **Data Warehouse** | Snowflake (multi-database: Raw Vault, Business Vault, Analytics) |
| **Transformation** | dbt (containerized, K8s pods) |
| **Data Architecture** | Data Vault 2.0 (Hub / Link / Satellite) |
| **Data Quality** | Great Expectations, Monte Carlo Data |
| **In-Memory Analytics** | DuckDB (cross-cloud queries, JSON aggregation) |
| **Monitoring** | Datadog, Sentry, Slack alerts |
| **File Formats** | CSV, JSON, Parquet, Excel, Delta Lake, Avro, XML |
| **Compute** | Kubernetes pods, Docker containers |
| **Databases** | Snowflake, PostgreSQL, Teradata |
| **Integrations** | SFTP, REST APIs, SharePoint, Email/SES, SQS/Azure Queues |
| **Data Processing** | Pandas, PyArrow, DuckDB, Dask |

## Project Structure

```
azure-snowflake-project/
│
├── README.md                          ← You are here
├── Dockerfile                         ← Multi-stage Airflow container
│
├── dags/
│   ├── common/                        ← Shared libraries & utilities
│   │   ├── constants.py               ← Enums: providers, sources, pools, schedules
│   │   ├── defaults.py                ← Default args, callbacks, SQS notifications
│   │   ├── environments.py            ← Multi-cloud credential injection
│   │   ├── scheduling_utils.py        ← Hash-based schedule randomization
│   │   │
│   │   ├── operators/                 ← Custom Airflow operators
│   │   │   ├── cloud_data_to_parquet_operator.py   ← CSV/JSON/Excel → Parquet
│   │   │   ├── export_db_to_object_store_operator.py ← DB → Parquet streaming
│   │   │   ├── sqs_data_to_cloud_operator.py       ← SQS queue → Cloud storage
│   │   │   ├── duckdb_operator.py                  ← DuckDB cross-cloud SQL
│   │   │   ├── sharepoint_to_cloud_operator.py     ← SharePoint → S3/Blob
│   │   │   └── datavault_operator.py               ← Data Vault MERGE loading
│   │   │
│   │   ├── hooks/                     ← Custom Airflow hooks
│   │   │   └── snowflake_hook.py      ← Auto query-tagging for cost attribution
│   │   │
│   │   ├── sensors/                   ← Custom sensors
│   │   │   └── sense_or_config.py     ← Polymorphic file sensor TaskGroup
│   │   │
│   │   ├── normalizers/               ← Data normalization
│   │   │   ├── data_normalizer.py     ← Base: column mapping, type coercion
│   │   │   └── csv_normalizer.py      ← CSV-specific: delimiters, encoding
│   │   │
│   │   ├── dbt/                       ← dbt integration
│   │   │   ├── dbt_operator.py        ← K8s-based dbt execution
│   │   │   └── model_change_tracker.py ← SQS/Azure Queue change tracking
│   │   │
│   │   ├── great_expectations/        ← Data quality
│   │   │   └── operators.py           ← GE validation with Slack alerts
│   │   │
│   │   ├── factories/                 ← DAG & task factories
│   │   │   ├── task_factory.py        ← Reusable task creation shortcuts
│   │   │   └── scraper_dag_factory.py ← K8s web scraper DAG generator
│   │   │
│   │   ├── pipelines_builder/         ← Generic pipeline scaffolding
│   │   │   └── builder.py             ← Full pipeline from config
│   │   │
│   │   ├── kubernetes/                ← K8s pod management
│   │   │   └── verbose_pod_operator.py ← Enhanced error diagnostics
│   │   │
│   │   ├── notifications/             ← Alert system
│   │   │   └── failure_alert.py       ← Slack, Sentry, SLA miss alerts
│   │   │
│   │   ├── timetables/                ← Custom schedules
│   │   │   └── fiscal_calendar.py     ← 52/53-week fiscal year timetable
│   │   │
│   │   ├── macros/                    ← Jinja2 template macros
│   │   │   └── fiscal_date.py         ← Fiscal date calculations
│   │   │
│   │   ├── handlers/                  ← Cloud storage abstraction
│   │   │   └── s3_handler.py          ← S3 read/write/list/exists
│   │   │
│   │   ├── rest_clients/              ← HTTP client framework
│   │   │   └── rest_adapter.py        ← Retry, masking, error handling
│   │   │
│   │   ├── mappers/                   ← Data transformation maps
│   │   │   └── data_vault_mapper.py   ← Business key null handling
│   │   │
│   │   ├── datalake/                  ← Data lake utilities
│   │   │   └── datalake_helpers.py    ← Cross-cloud copy, archival
│   │   │
│   │   └── sql/                       ← SQL templates
│   │       ├── hub_product.sql        ← Data Vault hub MERGE
│   │       ├── link_product_location.sql ← Data Vault link MERGE
│   │       └── satellite_product_details.sql ← DV satellite with HASHDIFF
│   │
│   ├── azure_dags/                    ← Pipeline DAGs (1-2 per pattern)
│   │   ├── sftp_vendor_ingestion/     ← SFTP → Blob → Parquet → DV → dbt
│   │   ├── api_vendor_ingestion/      ← REST API → DuckDB → Snowflake
│   │   ├── s3_file_ingestion/         ← S3 sensor → validate → DV → dbt
│   │   ├── sharepoint_ingestion/      ← SharePoint → Blob → Parquet
│   │   ├── web_scraper/               ← K8s scraper factory → process
│   │   ├── email_trigger_pipeline/    ← Lambda trigger → process attachment
│   │   ├── sqs_consumer/              ← SQS → selective dbt re-runs
│   │   ├── cross_cloud_transfer/      ← AWS → Azure migration (DuckDB)
│   │   ├── batch_processing/          ← Dynamic task mapping (fan-out/in)
│   │   ├── international_region/      ← Multi-region with abstract base
│   │   ├── dbt_orchestration/         ← dbt full refresh + docs + test
│   │   └── report_email_export/       ← Snowflake → Excel → Email
│   │
│   ├── datavault/                     ← Data Vault YAML configurations
│   │   └── sample_vendor_config.yml   ← Hub/Link/Satellite definitions
│   │
│   ├── maintenance_dags/              ← Housekeeping
│   │   └── db_cleanup_dag.py          ← Airflow metadata cleanup
│   │
│   └── platform/                      ← Infrastructure monitoring
│       └── snowflake_monitoring_dag.py ← Warehouse cost tracking
│
├── tests/                             ← DAG import & structure tests
│   └── test_sample_dag.py
│
├── plugins/                           ← Airflow plugins (admin tools, macros)
├── scripts/                           ← Setup and deployment scripts
└── config/                            ← Airflow and environment configuration
```

## Data Pipeline Patterns

### 1. SFTP Vendor Ingestion
**[dags/azure_dags/sftp_vendor_ingestion/](dags/azure_dags/sftp_vendor_ingestion/)**

```
SFTPSensor ──→ SFTPToBlob ──→ CloudDataToParquet ──→ GreatExpectations ──→ DataVault ──→ dbt
(wait for file)  (transfer)    (CSV → Parquet)       (validate)           (MERGE)     (transform)
```
- Reschedule-mode sensor (frees worker while waiting)
- Column mapping normalizer
- Hard-fail validation before warehouse load

### 2. REST API Ingestion with DuckDB
**[dags/azure_dags/api_vendor_ingestion/](dags/azure_dags/api_vendor_ingestion/)**

```
CheckAPI ──→ BranchPython ──→ PaginatedExtract ──→ DuckDB Aggregate ──→ COPY INTO Snowflake
                  │
                  └──→ Skip (API unavailable)
```
- TaskFlow API decorators (`@dag`, `@task`)
- REST client with retry and credential masking
- DuckDB for JSON → Parquet aggregation without warehouse compute

### 3. S3 File Ingestion with Data Vault
**[dags/azure_dags/s3_file_ingestion/](dags/azure_dags/s3_file_ingestion/)**

```
S3KeySensor ──→ Normalize ──→ Validate ──→ DataVault ──→ dbt ──→ SQS Notify
(wildcard)      (Parquet)     (GE suite)   (Hub+Sat)    (BV)   (downstream)
```
- Wildcard S3 sensor for glob pattern matching
- SQS callback notifies downstream consumers of table updates

### 4. SharePoint Document Ingestion
**[dags/azure_dags/sharepoint_ingestion/](dags/azure_dags/sharepoint_ingestion/)**

```
SharePointSensor ──→ SharePointToCloud ──→ Excel→Parquet ──→ Load
```
- Graph API integration for SharePoint Online
- Excel (xlsx) normalization to Parquet

### 5. Kubernetes Web Scraper
**[dags/azure_dags/web_scraper/](dags/azure_dags/web_scraper/)**

```
GenerateParams ──→ [K8s Pod per chunk] ──→ TriggerDagRun (processing)
                    (proxy rotation)
```
- Factory-generated DAG from configuration
- Parameter chunking for parallel scraping
- Proxy pool management

### 6. Email-Triggered Pipeline
**[dags/azure_dags/email_trigger_pipeline/](dags/azure_dags/email_trigger_pipeline/)**

```
Lambda/CloudFunction ──trigger──→ ParseConfig ──→ DownloadAttachment ──→ Process ──→ Load
```
- Schedule=None (externally triggered only)
- DAG run configuration parsing
- Multi-format attachment processing (CSV, Excel, PDF)

### 7. SQS-Driven dbt Re-runs
**[dags/azure_dags/sqs_consumer/](dags/azure_dags/sqs_consumer/)**

```
Poll SQS Queue ──→ Deduplicate Models ──→ Build --select ──→ dbt run (changed only)
```
- Event-driven transformation (only re-runs changed models)
- Decouples ingestion from transformation timing
- Model change tracker (SQS or Azure Queue backends)

### 8. Cross-Cloud Data Migration
**[dags/azure_dags/cross_cloud_transfer/](dags/azure_dags/cross_cloud_transfer/)**

```
[Per dataset in parallel]
  DuckDB: read S3 ──→ write Azure Blob ──→ Validate row counts
  DuckDB: Delta Lake scan ──→ Parquet conversion ──→ Validate
```
- DuckDB as lightweight cross-cloud transfer engine
- Delta Lake to Parquet format conversion
- Parallel dataset migration via TaskGroup

### 9. Batch Multi-File Processing
**[dags/azure_dags/batch_processing/](dags/azure_dags/batch_processing/)**

```
ListFiles ──→ [Dynamic Task Mapping: process each file] ──→ Aggregate ──→ Load
              (fan-out: 1 task per file)                    (fan-in)
```
- Airflow 2.x dynamic task mapping (`.expand()`)
- Runtime-determined parallelism based on file count
- Fan-out / fan-in pattern

### 10. International Multi-Region
**[dags/azure_dags/international_region/](dags/azure_dags/international_region/)**

```
For each region (Canada, EU, LatAm):
  RegionalTransform ──→ Normalize (region-specific columns) ──→ Load
```
- Abstract base class pattern for region-specific logic
- Loop-based DAG generation (one DAG per country)
- Handles encoding, currency, date format differences

### 11. dbt Orchestration
**[dags/azure_dags/dbt_orchestration/](dags/azure_dags/dbt_orchestration/)**

```
dbt run --full-refresh ──→ dbt test ──→ dbt docs generate
```
- Kubernetes pod execution with Snowflake RSA keypair auth
- Warehouse override for heavy workloads
- Model change tracking via message queues

### 12. Snowflake Report → Email
**[dags/azure_dags/report_email_export/](dags/azure_dags/report_email_export/)**

```
Snowflake Query ──→ Format as Excel ──→ Email via SES
```
- Templated SQL with Jinja2 date interpolation
- Excel/CSV report generation
- SES email delivery with zip compression

## Key Design Patterns

### Data Vault 2.0
**[dags/common/sql/](dags/common/sql/) | [dags/datavault/](dags/datavault/)**

- **Hub tables**: SHA1 hash keys from business keys, MERGE INTO for idempotency
- **Link tables**: Composite hash keys connecting multiple hubs
- **Satellite tables**: HASHDIFF-based SCD Type 2 change tracking
- **YAML configuration**: Declarative entity definitions consumed by DataVaultOperator

### Sense-or-Config Sensor Pattern
**[dags/common/sensors/sense_or_config.py](dags/common/sensors/sense_or_config.py)**

Unified TaskGroup that abstracts file detection across S3, Azure Blob, and SFTP:
- `KEY_MATCH`: Exact file path
- `PATTERN_MATCH`: Glob/prefix matching
- `NO_OP`: Skip sensing, use pre-configured path

### Pipeline Builder (Cookie-Cutter DAGs)
**[dags/common/pipelines_builder/builder.py](dags/common/pipelines_builder/builder.py)**

Generate complete pipelines from parameters — a single `generic_dag()` call scaffolds:
Sense → Ingest → Normalize → Validate → Data Vault → dbt → Notify

### Factory Patterns
**[dags/common/factories/](dags/common/factories/)**

- **Task Factory**: Shorthand for common operator instantiation
- **Scraper Factory**: Generate K8s scraper DAGs from configuration
- **DV Load Factory**: DataVault loading with optional dynamic task mapping

### Multi-Cloud Abstraction
- Cloud-agnostic operators accept `cloud` parameter (aws/azure)
- Handler pattern provides unified read/write interface
- DuckDB bridges S3 and Azure Blob for cross-cloud queries
- Credential injection adapts per cloud (IAM roles, SAS tokens, etc.)

### Custom Fiscal Calendar
**[dags/common/timetables/fiscal_calendar.py](dags/common/timetables/fiscal_calendar.py)**

52/53-week fiscal year timetable for period-based scheduling, with Jinja2 macros for fiscal date interpolation in SQL templates.

### Observability Stack
- **Slack**: Failure, SLA miss, and dbt error notifications
- **Sentry**: Exception tracking for non-Airflow errors
- **Monte Carlo Data**: Data freshness and quality monitoring
- **Datadog**: Infrastructure and Snowflake cost metrics
- **Snowflake Query Tags**: Automatic JSON tags for cost attribution

## Execution Environment

```
┌───────────────────────────────────────────────────┐
│  Kubernetes Cluster                               │
│                                                   │
│  ┌────────────────┐  ┌─────────────────────────┐  │
│  │ Airflow        │  │ Worker Pods             │  │
│  │ Scheduler      │  │ (KubernetesExecutor)    │  │
│  │ Webserver      │  │                         │  │
│  │ Triggerer      │  │ ┌──────┐ ┌───────┐      │  │
│  └────────────────┘  │ │ dbt  │ │Scraper│      │  │
│                      │ │ Pod  │ │ Pod   │      │  │
│  ┌────────────────┐  │ └──────┘ └───────┘      │  │
│  │ PostgreSQL     │  │                         │  │
│  │ (metadata DB)  │  │ ┌──────┐ ┌──────┐       │  │
│  └────────────────┘  │ │Task  │ │Task  │       │  │
│                      │ │ Pod  │ │ Pod  │       │  │
│                      │ └──────┘ └──────┘       │  │
│                      └─────────────────────────┘  │
└───────────────────────────────────────────────────┘
```

## Quick Start

```bash
# Build the Docker image
docker build -t airflow-platform .

# Run locally with docker-compose (not included in demo)
# In production: deployed via Helm chart to Kubernetes

# Run DAG tests
pytest tests/ -v
```

---

*This is a sanitized demonstration project showcasing data pipeline architecture patterns. All business-specific names, credentials, and URLs have been replaced with generic samples.*
