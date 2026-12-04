"""marketing_daily: Airflow DAG for the Marketing / User Acquisition pipeline.

Phase 1: ingest only. One task per platform pulls ad x country x day reports from
the source API into BigQuery bronze_marketing (include/ingest/marketing.py).
Phase 2 will add the dbt task group (staging -> silver -> gold) after the ingest tasks.

Schedule: 01:00 UTC daily. Day D's data is published at ~00:10 UTC on D+1.
Window:   the 3 report dates before the run date (installs/purchases keep changing for
          3 days), each date's partition is overwritten, so re-runs never duplicate rows.
Backfill: trigger manually with params start/end (YYYY-MM-DD), e.g. 2026-06-30 .. 2026-11-30.
"""
from __future__ import annotations

from datetime import date, timedelta, timezone

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

PLATFORMS = ("meta", "tiktok", "google")


@dag(
    dag_id="marketing_daily",
    description="Marketing ads APIs (Meta, TikTok, Google Ads) -> BigQuery bronze_marketing",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "data-platform",
        # Transient problems (data not published yet, network, 5xx after client retries)
        "retries": 3,
        "retry_delay": timedelta(minutes=15),
        "execution_timeout": timedelta(minutes=45),
    },
    params={
        "start": Param(None, type=["null", "string"], format="date",
                       description="Backfill only: first report date (YYYY-MM-DD). Leave empty for the daily window."),
        "end": Param(None, type=["null", "string"], format="date",
                     description="Backfill only: last report date (YYYY-MM-DD). Leave empty for the daily window."),
    },
    tags=["marketing", "ingest", "bronze"],
    doc_md=__doc__,
)
def marketing_daily():

    @task
    def ingest(platform: str) -> dict[str, int]:
        # Imported inside the task so DAG parsing stays fast and never needs API tokens
        from include.ads_api.http_client import ApiError
        from include.ingest.marketing import ingest_platform, report_window

        context = get_current_context()
        params = context["params"]

        if params.get("start") or params.get("end"):
            if not (params.get("start") and params.get("end")):
                raise AirflowFailException("Params start and end must be given together")
            start, end = date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
        else:
            run_date = context["dag_run"].run_after.astimezone(timezone.utc).date()
            start, end = report_window(run_date)

        print(f"{platform}: report dates {start} .. {end}")
        try:
            counts = ingest_platform(platform, start, end)
        except (ApiError, ValueError) as exc:
            # Bad token / bad request / bad params: retrying cannot fix it
            raise AirflowFailException(f"{platform}: {exc}") from exc

        summary = {str(d): n for d, n in counts.items()}
        print(f"{platform}: rows per report date {summary}")
        return summary

    for platform in PLATFORMS:
        ingest.override(task_id=f"ingest_{platform}")(platform=platform)


marketing_daily()
