"""
DAG: Airflow Metadata Database Cleanup

Demonstrates:
- Maintenance DAG for Airflow housekeeping
- Configurable retention via Airflow Variables
- Bash operator with dynamic Jinja2 templating
- Dry-run mode for safe testing
- Scheduled daily cleanup of old metadata records

Keeps the Airflow metadata DB healthy by removing old DAG runs,
task instances, logs, and XCom entries beyond the retention window.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

from common.defaults import Team, default_dag_args

DAG_ID = "airflow_metadata_db_cleanup"

# Configurable via Airflow Variables:
#   cleanup_days_to_keep: number of days to retain (default: 30)
#   cleanup_dry_run: "true" for dry-run mode (default: "false")
#   cleanup_tables: comma-separated tables to clean (default: all)

CLEANUP_COMMAND = """
set -euo pipefail

DAYS_TO_KEEP="{{ var.value.get('cleanup_days_to_keep', '30') }}"
DRY_RUN="{{ var.value.get('cleanup_dry_run', 'false') }}"
CUTOFF_DATE=$(date -d "-${DAYS_TO_KEEP} days" +%Y-%m-%d)

echo "Cleanup: removing records older than ${CUTOFF_DATE} (dry_run=${DRY_RUN})"

TABLES=("dag_run" "task_instance" "log" "xcom" "task_reschedule" "rendered_task_instance_fields")

for TABLE in "${TABLES[@]}"; do
    COUNT=$(airflow db shell -c "SELECT COUNT(*) FROM ${TABLE} WHERE execution_date < '${CUTOFF_DATE}';" 2>/dev/null || echo "0")
    echo "Table ${TABLE}: ${COUNT} records to remove"

    if [ "${DRY_RUN}" = "false" ]; then
        airflow db clean --clean-before-timestamp "${CUTOFF_DATE}" --table "${TABLE}" --skip-archive -y || true
        echo "Cleaned ${TABLE}"
    fi
done

echo "Cleanup complete"
"""

with DAG(
    dag_id=DAG_ID,
    default_args=default_dag_args(owner=Team.DATA_PLATFORM),
    schedule="0 3 * * *",  # Daily at 3 AM
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["maintenance", "cleanup"],
) as dag:

    start = EmptyOperator(task_id="start")

    cleanup = BashOperator(
        task_id="cleanup_metadata_db",
        bash_command=CLEANUP_COMMAND,
    )

    end = EmptyOperator(task_id="end")

    start >> cleanup >> end
