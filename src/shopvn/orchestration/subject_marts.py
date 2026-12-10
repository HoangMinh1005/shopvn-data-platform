"""Allocate an audit path for subject marts without using caller-controlled path segments."""

from shopvn.config import ProjectPaths
from shopvn.orchestration.ops import run_key


def prepare_folder(**context):
    run = context["dag_run"]
    key = run_key(run.run_id, "shopvn_subject_marts")
    return str(ProjectPaths.from_env().runtime / "subject-marts" / key)
