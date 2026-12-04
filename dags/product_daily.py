"""product_daily: Airflow DAG, Firebase / GA4 events raw_zone -> BigQuery bronze_product.ga4_events.

Phase 1 (ingest only): wait_for_source -> load_bronze.
Phase 2 will add the dbt task group (staging flat events -> silver -> gold) after load_bronze.

Schedule: 01:00 UTC daily (the table for day D appears in raw_zone at ~21:00 UTC on D).
Window:   the 3 event dates before the run date: GA4 can deliver late events for ~72 hours.
          Each date's partition is overwritten, so re-runs never duplicate rows.
Backfill: trigger manually with params start/end (YYYY-MM-DD). Data starts 2026-11-05.
"""
from __future__ import annotations

from datetime import date, timedelta, timezone

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException


def _window() -> tuple[date, date]:
    """Event dates for this run: params for a backfill, otherwise the 3 days before the run date."""
    from include.firebase.events import report_window

    ctx = get_current_context()
    p = ctx["params"]
    if p.get("start") or p.get("end"):
        if not (p.get("start") and p.get("end")):
            raise AirflowFailException("Params start and end must be given together")
        return date.fromisoformat(p["start"]), date.fromisoformat(p["end"])
    return report_window(ctx["dag_run"].run_after.astimezone(timezone.utc).date())


@dag(
    dag_id="product_daily",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=8),
    default_args={"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=10),
                  "execution_timeout": timedelta(minutes=60)},
    params={
        "start": Param(None, type=["null", "string"], format="date", description="Backfill only: first event date"),
        "end": Param(None, type=["null", "string"], format="date", description="Backfill only: last event date"),
    },
    tags=["product", "ingest", "bronze"],
    doc_md=__doc__,
)
def product_daily():

    # Wait (up to 6 h, check every 15 min) until the Data Transfer has created the newest day's table
    @task.sensor(poke_interval=15 * 60, timeout=6 * 60 * 60, mode="reschedule")
    def wait_for_source() -> bool:
        from include.bigquery.load import get_client
        from include.firebase.events import source_rows, source_table

        _, end = _window()
        client = get_client()
        rows = source_rows(client, end)
        print(f"{source_table(client, end)}: {rows} rows")
        return rows > 0

    @task
    def load_bronze() -> dict:
        from include.bigquery.load import get_client
        from include.firebase.events import copy_day

        start, end = _window()
        print(f"Loading event dates {start} .. {end}")
        client = get_client()
        counts = {}
        d = start
        while d <= end:
            try:
                counts[str(d)] = copy_day(client, d)
            except ValueError as exc:
                raise AirflowFailException(str(exc)) from exc
            d += timedelta(days=1)
        print(f"Rows per event date: {counts}")
        return counts

    wait_for_source() >> load_bronze()


product_daily()
