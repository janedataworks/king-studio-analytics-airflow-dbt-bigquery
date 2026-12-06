"""DAG integrity: every Airflow DAG file imports and keeps the project's rules.

Needs Airflow + Cosmos + the dbt venv, so CI runs it inside the Airflow image (job dag-import).
Skipped where Airflow is not installed (the plain Python job).
"""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("cosmos")

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAILY = {"marketing_daily", "product_daily"}
EXPECTED = DAILY | {"dbt_manual_shared"}


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == EXPECTED


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_common_rules(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert dag.max_active_runs == 1, "two runs must never write the same partitions"
    assert dag.catchup is False
    assert dag.tags, "tags are used to filter the UI"
    assert dag.doc_md, "the docstring is shown in the UI"
    assert all(t.owner == "data-platform" for t in dag.tasks)


@pytest.mark.parametrize("dag_id", sorted(DAILY))
def test_daily_dags(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    ids = set(dag.task_ids)
    assert "resolve_window" in ids
    dbt_tasks = [t for t in dag.tasks if t.task_id.startswith("dbt.")]
    assert dbt_tasks, "the Cosmos task group is missing"
    # dbt gets the same window ingest loaded
    runs = [t for t in dbt_tasks if t.task_id.endswith(".run")]
    assert runs and all(set(t.vars) == {"start_date", "end_date"} for t in runs)
    # every dbt task runs after resolve_window
    assert all("resolve_window" in t.get_flat_relative_ids(upstream=True) for t in dbt_tasks)
    # shared dimensions are built by dbt_manual_shared only
    assert not any(n in t.task_id for t in dbt_tasks for n in ("dim_date.", "dim_game.", "dim_country."))


def test_shared_dag_is_manual(dagbag):
    dag = dagbag.dags["dbt_manual_shared"]
    assert type(dag.timetable).__name__ == "NullTimetable", "manual only: schedule=None"
    assert any(t.task_id.startswith("dbt.dim_date") for t in dag.tasks)
