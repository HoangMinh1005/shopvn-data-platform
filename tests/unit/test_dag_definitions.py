"""Static checks of every DAG definition, without importing Airflow.

These run in the normal unit suite. The runtime check (DagBag import with a real
Airflow install) lives in tests/integration/test_dag_import.py.
"""

import ast
from pathlib import Path

import pytest

DAG_DIR = Path(__file__).resolve().parents[2] / "dags"
DAG_FILES = sorted(p for p in DAG_DIR.glob("*.py") if not p.name.startswith("_"))
EXPECTED_DAGS = {
    "inventory",
    "direct_finance",
    "marketplace",
    "logistics",
    "subject_marts",
}


def _dag_call(tree: ast.Module):
    for node in ast.walk(tree):
        if isinstance(node, ast.With):
            for item in node.items:
                call = item.context_expr
                if isinstance(call, ast.Call) and getattr(call.func, "id", "") == "DAG":
                    return call
    return None


def _kwargs(call: ast.Call) -> dict:
    return {kw.arg: kw.value for kw in call.keywords if kw.arg}


def test_every_expected_dag_file_exists():
    assert {p.stem for p in DAG_FILES} >= EXPECTED_DAGS


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.stem)
def test_dag_declares_required_operational_settings(path):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    call = _dag_call(tree)
    assert call is not None, f"{path.name}: no `with DAG(...)` block"
    kwargs = _kwargs(call)

    assert "catchup" in kwargs, f"{path.name}: catchup must be set explicitly"
    assert isinstance(kwargs["catchup"], ast.Constant) and kwargs["catchup"].value is False
    assert "schedule" in kwargs, f"{path.name}: schedule must be explicit"
    assert "deadline" in kwargs, f"{path.name}: a DeadlineAlert is required (SLA monitoring)"
    assert "default_args" in kwargs, f"{path.name}: default_args (retries, timeout) required"
    assert "tags" in kwargs, f"{path.name}: tags required for filtering in the UI"

    source = path.read_text(encoding="utf-8")
    assert "retries" in source, f"{path.name}: retries must be configured"
    assert "execution_timeout" in source, f"{path.name}: execution_timeout must be configured"
    assert "on_failure_callback" in source, f"{path.name}: failure callback must be configured"


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.stem)
def test_no_removed_airflow3_sla_argument(path):
    """Airflow 3.0 removed the SLA feature; `sla=` / `sla_miss_callback=` do nothing there."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.keyword):
            assert node.arg not in {"sla", "sla_miss_callback"}, (
                f"{path.name}: `{node.arg}` is removed in Airflow 3; use DeadlineAlert"
            )


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.stem)
def test_no_hardcoded_secret_literals(path):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            lowered = node.value.lower()
            assert "password=" not in lowered and "secret=" not in lowered, path.name
