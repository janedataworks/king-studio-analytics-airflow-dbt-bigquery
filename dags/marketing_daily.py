"""marketing_daily: Airflow DAG, Marketing ads APIs (Meta, TikTok, Google Ads) -> BigQuery bronze -> dbt -> gold.

resolve_window -> ingest_meta / ingest_tiktok / ingest_google (parallel) -> dbt (Cosmos task group,
selector `marketing`: source freshness -> staging -> silver -> gold, tests after each model).
Shared dimensions (dim_date, dim_game, dim_country, seeds) are built by dbt_manual_shared, not here.

Schedule: 01:00 UTC daily. Day D's numbers are published at ~00:10 UTC on D+1.
Window:   the 3 report dates before the run date (installs/purchases keep changing for 3 days).
          Ingest overwrites each date's bronze partition and dbt re-builds the same dates,
          so re-runs never duplicate rows.
Backfill: trigger manually with params start/end (YYYY-MM-DD). Data starts 2026-06-30.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from include.dbt_config import dbt_task_group

PLATFORMS = ("meta", "tiktok", "google")
FIRST_REPORT_DATE = date(2026, 6, 30)


@dag(
    dag_id="marketing_daily",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=8,          # limits parallel dbt queries on BigQuery
    dagrun_timeout=timedelta(hours=3),
    default_args={"owner": "data-platform", "retries": 3, "retry_delay": timedelta(minutes=15),
                  "execution_timeout": timedelta(minutes=45)},
    params={
        "start": Param(None, type=["null", "string"], format="date", description="Backfill only: first report date"),
        "end": Param(None, type=["null", "string"], format="date", description="Backfill only: last report date"),
    },
    tags=["marketing", "ingest", "dbt"],
    doc_md=__doc__,
)
def marketing_daily():

    @task(retries=0)
    def resolve_window() -> dict:
        from include.window import WindowError
        from include.window import resolve_window as _resolve

        ctx = get_current_context()
        try:
            window = _resolve(ctx["params"], ctx["dag_run"].run_after, FIRST_REPORT_DATE)
        except WindowError as exc:
            raise AirflowFailException(str(exc)) from exc
        print(f"Report dates {window['start']} .. {window['end']}")
        return window

    @task
    def ingest(platform: str, window: dict) -> dict:
        from include.ads_api import FETCHERS, HEALTH_URLS
        from include.ads_api.common import ApiError, DataNotReadyError, latest_report_date
        from include.bigquery.load import get_client, write_reference, write_report_day
        from include.window import window_dates

        start, end = date.fromisoformat(window["start"]), date.fromisoformat(window["end"])
        print(f"{platform}: report dates {start} .. {end}")

        # 1. Extract (retried by Airflow if the day is not published yet)
        latest = latest_report_date(HEALTH_URLS[platform])
        if end > latest:
            raise DataNotReadyError(f"{platform}: requested {end}, latest published {latest}")
        try:
            result = FETCHERS[platform](start, end)
        except ApiError as exc:  # bad token / bad request: retrying cannot fix it
            raise AirflowFailException(str(exc)) from exc

        # 2. Load: reference snapshots, then one partition per report date
        by_date = defaultdict(list)
        for row in result.rows:
            by_date[date.fromisoformat(row["report_date"])].append(row)
        if any(not start <= d <= end for d in by_date):
            raise RuntimeError(f"{platform}: API returned dates outside {start} .. {end}")

        client = get_client()
        loaded_at = datetime.now(UTC)
        for table_name, records in result.reference.items():
            write_reference(client, table_name, records, loaded_at)
        counts = {str(d): write_report_day(client, platform, d, by_date[d], loaded_at) for d in window_dates(window)}
        print(f"{platform}: rows per report date {counts}")
        return counts

    window = resolve_window()
    ingested = [ingest.override(task_id=f"ingest_{p}")(p, window) for p in PLATFORMS]
    ingested >> dbt_task_group("marketing")


marketing_daily()
