"""
DAG: Product Data Web Scraper

Demonstrates:
- Scraper DAG factory pattern for Kubernetes-based scraping
- Dynamic parameter generation from Airflow Variables
- Proxy rotation for distributed scraping
- Chunked pod execution for parallelism
- Post-scrape data processing pipeline

Pattern: Generate params → K8s scraper pods → Aggregate → Normalize → Load
"""
from datetime import datetime

from common.factories.scraper_dag_factory import create_scraper_dag
from common.defaults import Team

# Generate sample parameters (product codes to scrape)
SAMPLE_PARAMS = [
    {"product_code": f"PROD_{i:05d}", "region": "US"}
    for i in range(200)
]

# Use the factory to generate the DAG
dag = create_scraper_dag(
    dag_id="product_data_scraper",
    schedule="0 6 * * *",  # Daily at 6 AM
    owner=Team.DATA_PLATFORM,
    scraper_image="product-scraper",
    scraper_tag="{{ var.value.get('scraper_image_tag', 'latest') }}",
    parameters=SAMPLE_PARAMS,
    chunk_size=50,                     # 50 products per pod
    use_proxy=True,
    proxy_pool="residential",
    output_bucket="data-lake-raw",
    output_prefix="scraped/products",
    trigger_downstream_dag="scraper_data_processing",
    memory_limit="4Gi",
    tags=["scraper", "products", "kubernetes"],
)
