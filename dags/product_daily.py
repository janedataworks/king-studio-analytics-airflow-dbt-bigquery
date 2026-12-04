"""product_daily: Airflow DAG for the Product Analytics pipeline (Firebase / GA4 events).

Phase 1: ingest only.
  wait_for_source  waits until the Data Transfer has created raw_zone.events_intraday_<D-1>
  load_bronze      copies the shards D-3 .. D-1 unchanged into bronze_product.ga4_events
                   (one partition per date, overwritten)
Phase 2 will add the dbt task group (staging flat events -> silver -> gold) after load_bronze.

Schedule: 01:00 UTC daily (the shard for a day appears at ~21:00 UTC that day).
Window:   the 3 event dates before the run date: GA4 can deliver late events for ~72 hours.
Backfill: trigger manually with params start/end (YYYY-MM-DD), e.g. 2026-11-05 .. 2026-12-02.
"""
from __future__ import annotations

from datetime import date, timedelta, timezone

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException


def _date_window(context) -> tuple[date, date]:
    """(start, end) event dates for this run: params for a backfill, otherwise the last 3 days."""
    from include.ingest.product import report_window

    params = context["params"]
    if params.get("start") or params.get("end"):
        if not (params.get("start") and params.get("end")):
            raise AirflowFailException("Params start and end must be given together")
        return date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
    return report_window(context["dag_run"].run_after.astimezone(timezone.utc).date())


@dag(
    dag_id="product_daily",
    description="Firebase / GA4 events raw_zone -> BigQuery bronze_product",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=8),
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=60),
    },
    params={
        "start": Param(None, type=["null", "string"], format="date",
                       description="Backfill only: first event date (YYYY-MM-DD). Leave empty for the daily window."),
        "end": Param(None, type=["null", "string"], format="date",
                     description="Backfill only: last event date (YYYY-MM-DD). Leave empty for the daily window."),
    },
    tags=["product", "ingest", "bronze"],
    doc_md=__doc__,
)
def product_daily():

    # Reschedule mode frees the worker slot between checks
    @task.sensor(poke_interval=15 * 60, timeout=6 * 60 * 60, mode="reschedule")
    def wait_for_source() -> bool:
        from include.bigquery.client import get_client
        from include.firebase.source import is_ready, source_table_id

        _, end = _date_window(get_current_context())
        client = get_client()
        ready = is_ready(client, end)
        print(f"{source_table_id(client.project, end)} ready: {ready}")
        return ready

    @task
    def load_bronze() -> dict[str, int]:
        from include.ingest.product import ingest_range

        start, end = _date_window(get_current_context())
        print(f"Loading GA4 shards {start} .. {end}")
        try:
            counts = ingest_range(start, end)
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc
        summary = {str(d): n for d, n in counts.items()}
        print(f"Rows per event date: {summary}")
        return summary

    wait_for_source() >> load_bronze()


product_daily()
