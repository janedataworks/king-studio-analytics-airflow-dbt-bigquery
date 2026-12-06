"""product_daily: Airflow DAG, Firebase / GA4 events raw_zone -> BigQuery bronze_product.ga4_events -> dbt -> gold.

resolve_window -> wait_for_source -> load_bronze -> dbt (Cosmos task group, selector `product`:
source freshness -> flat events (staging) -> silver -> gold, tests after each model).
Shared dimensions (dim_date, dim_game, dim_country, seeds) are built by dbt_manual_shared, not here.

Schedule: 01:00 UTC daily (the table for day D appears in raw_zone at ~21:00 UTC on D).
Window:   the 3 event dates before the run date: GA4 can deliver late events for ~72 hours.
          Each date's bronze partition is overwritten and dbt re-builds the same dates,
          so re-runs never duplicate rows.
Backfill: trigger manually with params start/end (YYYY-MM-DD). Data starts 2026-11-05.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from include.dbt_config import dbt_task_group


@dag(
    dag_id="product_daily",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=8,          # limits parallel dbt queries on BigQuery
    dagrun_timeout=timedelta(hours=9),
    default_args={"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=10),
                  "execution_timeout": timedelta(minutes=60)},
    params={
        "start": Param(None, type=["null", "string"], format="date", description="Backfill only: first event date"),
        "end": Param(None, type=["null", "string"], format="date", description="Backfill only: last event date"),
    },
    tags=["product", "ingest", "dbt"],
    doc_md=__doc__,
)
def product_daily():

    @task(retries=0)
    def resolve_window() -> dict:
        from include.firebase.events import FIRST_EVENT_DATE
        from include.window import WindowError
        from include.window import resolve_window as _resolve

        ctx = get_current_context()
        try:
            window = _resolve(ctx["params"], ctx["dag_run"].run_after, FIRST_EVENT_DATE)
        except WindowError as exc:
            raise AirflowFailException(str(exc)) from exc
        print(f"Event dates {window['start']} .. {window['end']}")
        return window

    # Wait (up to 6 h, check every 15 min) until the Data Transfer has created the newest day's table
    @task.sensor(poke_interval=15 * 60, timeout=6 * 60 * 60, mode="reschedule")
    def wait_for_source(window: dict) -> bool:
        from include.bigquery.load import get_client
        from include.firebase.events import source_rows, source_table

        end = date.fromisoformat(window["end"])
        client = get_client()
        rows = source_rows(client, end)
        print(f"{source_table(client, end)}: {rows} rows")
        return rows > 0

    @task
    def load_bronze(window: dict) -> dict:
        from include.bigquery.load import get_client
        from include.firebase.events import copy_day
        from include.window import window_dates

        print(f"Loading event dates {window['start']} .. {window['end']}")
        client = get_client()
        counts = {}
        for d in window_dates(window):
            try:
                counts[str(d)] = copy_day(client, d)
            except ValueError as exc:
                raise AirflowFailException(str(exc)) from exc
        print(f"Rows per event date: {counts}")
        return counts

    window = resolve_window()
    wait_for_source(window) >> load_bronze(window) >> dbt_task_group("product")


product_daily()
