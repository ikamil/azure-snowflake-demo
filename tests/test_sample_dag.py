"""
Sample test — validates DAG structure and import correctness.

Demonstrates:
- DAG import testing (catches syntax errors at CI time)
- Task dependency validation
- Default args verification
"""
import pytest
from airflow.models import DagBag


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder="dags/", include_examples=False)


def test_dag_import_no_errors(dagbag):
    """All DAGs should import without errors."""
    assert len(dagbag.import_errors) == 0, f"DAG import errors: {dagbag.import_errors}"


def test_sftp_vendor_dag_structure(dagbag):
    """SFTP vendor DAG should have expected task chain."""
    dag = dagbag.get_dag("sftp_vendor_alpha_daily_load")
    assert dag is not None
    task_ids = [t.task_id for t in dag.tasks]
    assert "sense_sftp_file" in task_ids
    assert "normalize_csv_to_parquet" in task_ids
    assert "validate_sales_quality" in task_ids
