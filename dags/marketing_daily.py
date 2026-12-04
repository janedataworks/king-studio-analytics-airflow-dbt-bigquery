"""marketing_daily: Airflow DAG, Marketing ads APIs (Meta, TikTok, Google Ads) -> BigQuery bronze_marketing.

Phase 1 (ingest only): one task per platform, running in parallel.
Phase 2 will add the dbt task group (staging -> silver -> gold) after these tasks.

Schedule: 01:00 UTC daily. Day D's numbers are published at ~00:10 UTC on D+1.
Window:   the 3 report dates before the run date (installs/purchases keep changing for 3 days).
          Each date's partition is overwritten, so re-runs never duplicate rows.
Backfill: trigger manually with params start/end (YYYY-MM-DD). Data starts 2026-06-30.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

PLATFORMS = ("meta", "tiktok", "google")
LOOKBACK_DAYS = 3
FIRST_REPORT_DATE = date(2026, 6, 30)


@dag(
    dag_id="marketing_daily",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={"owner": "data-platform", "retries": 3, "retry_delay": timedelta(minutes=15),
                  "execution_timeout": timedelta(minutes=45)},
    params={
        "start": Param(None, type=["null", "string"], format="date", description="Backfill only: first report date"),
        "end": Param(None, type=["null", "string"], format="date", description="Backfill only: last report date"),
    },
    tags=["marketing", "ingest", "bronze"],
    doc_md=__doc__,
)
def marketing_daily():

    @task
    def ingest(platform: str) -> dict:
        from include.ads_api import FETCHERS, HEALTH_URLS
        from include.ads_api.common import ApiError, DataNotReadyError, latest_report_date
        from include.bigquery.load import get_client, write_reference, write_report_day

        # 1. Report dates: params for a backfill, otherwise the 3 days before the run date
        ctx = get_current_context()
        p = ctx["params"]
        if p.get("start") or p.get("end"):
            if not (p.get("start") and p.get("end")):
                raise AirflowFailException("Params start and end must be given together")
            start, end = date.fromisoformat(p["start"]), date.fromisoformat(p["end"])
        else:
            end = ctx["dag_run"].run_after.astimezone(timezone.utc).date() - timedelta(days=1)
            start = end - timedelta(days=LOOKBACK_DAYS - 1)
        if start > end or start < FIRST_REPORT_DATE:
            raise AirflowFailException(f"Invalid window {start} .. {end}")
        print(f"{platform}: report dates {start} .. {end}")

        # 2. Extract (retried by Airflow if the day is not published yet)
        latest = latest_report_date(HEALTH_URLS[platform])
        if end > latest:
            raise DataNotReadyError(f"{platform}: requested {end}, latest published {latest}")
        try:
            result = FETCHERS[platform](start, end)
        except ApiError as exc:  # bad token / bad request: retrying cannot fix it
            raise AirflowFailException(str(exc)) from exc

        # 3. Load: reference snapshots, then one partition per report date
        by_date = defaultdict(list)
        for row in result.rows:
            by_date[date.fromisoformat(row["report_date"])].append(row)
        if any(not start <= d <= end for d in by_date):
            raise RuntimeError(f"{platform}: API returned dates outside {start} .. {end}")

        client = get_client()
        loaded_at = datetime.now(timezone.utc)
        for table_name, records in result.reference.items():
            write_reference(client, table_name, records, loaded_at)
        counts = {}
        d = start
        while d <= end:
            counts[str(d)] = write_report_day(client, platform, d, by_date[d], loaded_at)
            d += timedelta(days=1)
        print(f"{platform}: rows per report date {counts}")
        return counts

    for platform in PLATFORMS:
        ingest.override(task_id=f"ingest_{platform}")(platform)


marketing_daily()
