"""
DAG: International / Multi-Region Data Ingestion

Demonstrates:
- Abstract base class pattern for region-specific implementations
- Multi-region DAG generation (one DAG per country)
- Region-specific transforms (currency, date formats, encoding)
- Azure Blob integration for regional data storage
- Loop-based DAG creation from configuration

Pattern: Regional config → Custom transform → Normalize → Load
"""
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Dict, List

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator

from common.constants import DAGInterval, FileFormat
from common.defaults import Team, default_dag_args, on_dag_failure_callback
from common.operators.cloud_data_to_parquet_operator import CloudDataToCloudParquetOperator


# ---------------------------------------------------------------------------
# Abstract base for regional ingestion
# ---------------------------------------------------------------------------
class BaseRegionalIngestion(ABC):
    """
    Base class for region-specific data ingestion logic.
    Each region subclass defines its own transform and storage config.
    """

    @abstractmethod
    def get_source_path(self, ds: str) -> str:
        """Return the cloud storage path for this region's source data."""

    @abstractmethod
    def transform(self, raw_data: bytes) -> bytes:
        """Apply region-specific transformations (encoding, currency, etc.)."""

    @abstractmethod
    def get_column_mapping(self) -> Dict[str, str]:
        """Return region-specific column name mapping."""


class CanadaIngestion(BaseRegionalIngestion):
    """Canada region: bilingual headers, CAD currency."""

    def get_source_path(self, ds: str) -> str:
        return f"international/ca/sales/{ds}/daily_report.csv"

    def transform(self, raw_data: bytes) -> bytes:
        # Handle French/English bilingual headers
        return raw_data

    def get_column_mapping(self) -> Dict[str, str]:
        return {
            "Code_Produit": "product_code",
            "Ventes_Unites": "unit_sales",
            "Revenus_CAD": "revenue_local",
            "Magasin": "store_code",
            "Date_Vente": "sale_date",
        }


class EUIngestion(BaseRegionalIngestion):
    """EU region: Euro currency, dd/mm/yyyy dates, UTF-8 with BOM."""

    def get_source_path(self, ds: str) -> str:
        return f"international/eu/sales/{ds}/daily_report.csv"

    def transform(self, raw_data: bytes) -> bytes:
        # Handle BOM, European date formats, decimal commas
        return raw_data

    def get_column_mapping(self) -> Dict[str, str]:
        return {
            "Artikelnummer": "product_code",
            "Absatzmenge": "unit_sales",
            "Umsatz_EUR": "revenue_local",
            "Filiale": "store_code",
            "Verkaufsdatum": "sale_date",
        }


class LatAmIngestion(BaseRegionalIngestion):
    """Latin America region: mixed currencies, Spanish headers."""

    def get_source_path(self, ds: str) -> str:
        return f"international/latam/sales/{ds}/reporte_diario.csv"

    def transform(self, raw_data: bytes) -> bytes:
        return raw_data

    def get_column_mapping(self) -> Dict[str, str]:
        return {
            "Codigo_Producto": "product_code",
            "Unidades_Vendidas": "unit_sales",
            "Ingresos_MXN": "revenue_local",
            "Tienda": "store_code",
            "Fecha_Venta": "sale_date",
        }


# ---------------------------------------------------------------------------
# DAG generation: one DAG per region
# ---------------------------------------------------------------------------
REGIONS = {
    "canada": CanadaIngestion(),
    "eu": EUIngestion(),
    "latam": LatAmIngestion(),
}

for region_name, ingestion in REGIONS.items():
    dag_id = f"international_{region_name}_daily_sales"

    with DAG(
        dag_id=dag_id,
        default_args=default_dag_args(owner=Team.INTERNATIONAL),
        schedule=DAGInterval.START_OF_DAY,
        start_date=datetime(2023, 6, 1),
        catchup=False,
        max_active_runs=1,
        on_failure_callback=on_dag_failure_callback,
        tags=["international", region_name],
    ) as dag:

        start_task = EmptyOperator(task_id="start")

        @task(task_id="apply_regional_transform")
        def regional_transform(region=region_name, **context):
            """Apply region-specific transformations before normalization."""
            ds = context["ds"]
            source_path = ingestion.get_source_path(ds)
            # Read, transform, write back
            return source_path

        transform_task = regional_transform()

        normalize = CloudDataToCloudParquetOperator(
            task_id="normalize_to_parquet",
            source_key=f"international/{region_name}/sales/{{{{ ds }}}}/daily_report.csv",
            destination_key=f"staging/international/{region_name}/sales/{{{{ ds_nodash }}}}/data.parquet",
            source_bucket="intl-data-lake",
            destination_bucket="intl-data-lake",
            file_format=FileFormat.CSV,
            normalizer_kwargs={"column_mapping": ingestion.get_column_mapping()},
        )

        load = EmptyOperator(task_id="load_to_warehouse")
        end_task = EmptyOperator(task_id="end")

        start_task >> transform_task >> normalize >> load >> end_task

    # Register DAG in global namespace
    globals()[dag_id] = dag
