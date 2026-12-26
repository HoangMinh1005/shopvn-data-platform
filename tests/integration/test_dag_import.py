"""Runtime DAG import check with a real Airflow install (skipped when Airflow is absent).

Run inside the Airflow image, where the DAG folder and shopvn package are mounted:
  docker exec <airflow-scheduler> python -m pytest -q /workspace/tests/integration/test_dag_import.py
Or check the scheduler's own view:
  docker exec <airflow-scheduler> airflow dags list-import-errors
"""

from pathlib import Path

import pytest

airflow_models = pytest.importorskip("airflow.models", reason="Airflow not installed here")

DAG_DIR = Path(__file__).resolve().parents[2] / "dags"
EXPECTED = {"shopvn_inventory_observation", "shopvn_direct_finance", "shopvn_marketplace_finance",
            "shopvn_logistics_operations", "shopvn_subject_marts"}


@pytest.fixture(scope="module")
def dagbag():
    return airflow_models.DagBag(dag_folder=str(DAG_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_are_registered(dagbag):
    assert EXPECTED <= set(dagbag.dags)


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_catchup_disabled_and_deadline_present(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert dag.catchup is False
    assert dag.deadline is not None
    assert dag.tasks, "DAG has no tasks"
