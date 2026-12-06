"""Cosmos settings shared by every Airflow DAG that runs dbt (marketing_daily, product_daily, dbt_manual_shared).

Each dbt model, seed, source freshness check and test becomes one Airflow task, ordered by ref().
- profiles.yml in the dbt project; target from DBT_TARGET (dev | prod), so the same DAG code runs everywhere.
- dbt runs from its own venv (see airflow/Dockerfile).
- dbt packages (dbt_utils) are installed once by airflow-init (`dbt deps`), not by every task.
- The run window is passed to dbt as --vars, read from the resolve_window task's XCom,
  so dbt re-builds exactly the dates ingest loaded.
"""
from __future__ import annotations

import os
from pathlib import Path

from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, SourceRenderingBehavior, TestBehavior

DBT_PROJECT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt/king_studio"))
DBT_EXECUTABLE = Path(os.environ.get("DBT_VENV_PATH", "/opt/airflow/dbt_venv")) / "bin" / "dbt"

project_config = ProjectConfig(dbt_project_path=DBT_PROJECT_DIR, install_dbt_deps=False)

profile_config = ProfileConfig(
    profile_name="king_studio",
    target_name=os.environ.get("DBT_TARGET", "dev"),
    profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
)

execution_config = ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE)

WINDOW_VARS = {
    "start_date": "{{ ti.xcom_pull(task_ids='resolve_window')['start'] }}",
    "end_date": "{{ ti.xcom_pull(task_ids='resolve_window')['end'] }}",
}


def dbt_task_group(selector: str, *, group_id: str = "dbt", window: bool = True) -> DbtTaskGroup:
    """Task group for one selector of selectors.yml (marketing | product | shared)."""
    return DbtTaskGroup(
        group_id=group_id,
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,          # needed for selector=
            selector=selector,
            dbt_deps=False,
            test_behavior=TestBehavior.AFTER_EACH,  # a failing test stops the models below it
            # one freshness task per bronze source: ingest ran but loaded nothing -> stop early
            source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
            # tests with several parents (fact -> dim, silver = gold reconciliation) run after all of them
            should_detach_multiple_parents_tests=True,
        ),
        operator_args={"vars": WINDOW_VARS} if window else {},
    )
