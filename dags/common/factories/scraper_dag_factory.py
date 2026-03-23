"""
Web Scraper DAG Factory — generates scraper DAGs from configuration.

Demonstrates:
- Factory pattern for Kubernetes-based web scraping DAGs
- Proxy management for distributed scraping
- Parameter chunking for parallel pod execution
- Dynamic DAG generation from configuration dictionaries
- TaskGroup-based scraper pod orchestration
- Optional downstream DAG triggering on completion
"""
from datetime import timedelta
from typing import Dict, List, Optional

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

from common.defaults import default_dag_args, docker_image, on_dag_failure_callback
from common.kubernetes.verbose_pod_operator import VerboseKubernetesPodOperator


def create_scraper_dag(
    dag_id: str,
    schedule: str,
    owner: str,
    scraper_image: str,
    scraper_tag: str = "latest",
    parameters: Optional[List[Dict]] = None,
    chunk_size: int = 50,
    use_proxy: bool = True,
    proxy_pool: str = "residential",
    output_bucket: str = "",
    output_prefix: str = "",
    trigger_downstream_dag: Optional[str] = None,
    memory_limit: str = "4Gi",
    tags: Optional[List[str]] = None,
) -> DAG:
    """
    Generates a DAG that runs a containerized web scraper on Kubernetes.

    Pipeline:
    1. Chunk parameters into batches for parallel execution
    2. Launch K8s pods (one per chunk) with proxy configuration
    3. Each pod writes results to cloud storage
    4. Optionally trigger a downstream processing DAG

    Parameters are chunked to control concurrency and avoid
    rate limiting from target websites.
    """
    dag_args = default_dag_args(owner=owner)

    with DAG(
        dag_id=dag_id,
        default_args=dag_args,
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        on_failure_callback=on_dag_failure_callback,
        tags=tags or ["scraper"],
    ) as dag:

        start = EmptyOperator(task_id="start")
        end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

        # Build scraper pod tasks
        image = docker_image(scraper_image, scraper_tag)
        params = parameters or [{}]

        # Chunk parameters for parallel execution
        chunks = [params[i: i + chunk_size] for i in range(0, len(params), chunk_size)]

        with TaskGroup(group_id="scraper_pods") as scraper_group:
            for idx, chunk in enumerate(chunks):
                env_vars = {
                    "PARAMETERS": str(chunk),
                    "OUTPUT_BUCKET": output_bucket,
                    "OUTPUT_PREFIX": f"{output_prefix}/{{{{ ds_nodash }}}}/chunk_{idx:04d}",
                }

                if use_proxy:
                    env_vars["PROXY_POOL"] = proxy_pool
                    env_vars["USE_PROXY"] = "true"

                VerboseKubernetesPodOperator(
                    task_id=f"scrape_chunk_{idx:04d}",
                    image=image,
                    cmds=["python", "scraper.py"],
                    env_vars=env_vars,
                    container_resources={
                        "requests": {"memory": "1Gi", "cpu": "500m"},
                        "limits": {"memory": memory_limit, "cpu": "1000m"},
                    },
                    get_logs=True,
                    is_delete_operator_pod=True,
                )

        start >> scraper_group

        # Optional: trigger downstream processing DAG
        if trigger_downstream_dag:
            trigger = TriggerDagRunOperator(
                task_id="trigger_processing",
                trigger_dag_id=trigger_downstream_dag,
                conf={"source_prefix": f"{output_prefix}/{{{{ ds_nodash }}}}"},
            )
            scraper_group >> trigger >> end
        else:
            scraper_group >> end

    return dag
