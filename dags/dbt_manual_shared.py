"""dbt_manual_shared: Airflow DAG, manual only. Builds what both daily DAGs share (dbt selector `shared`):
seeds (games, game_accounts, countries, firebase_events, firebase_event_params) and
gold_shared dimensions (dim_date, dim_game, dim_country), with their tests.

Kept out of marketing_daily / product_daily so two DAGs never write the same table.
Trigger it after a seed CSV changes (new game, new ad account, new GA4 event) and once on a new
environment, before the first daily run.
A seed whose columns changed needs a full refresh, run by hand:
  dbt build --selector shared --full-refresh
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag

from include.dbt_config import dbt_task_group


@dag(
    dag_id="dbt_manual_shared",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["shared", "dbt", "manual"],
    doc_md=__doc__,
)
def dbt_manual_shared():
    dbt_task_group("shared", window=False)


dbt_manual_shared()
