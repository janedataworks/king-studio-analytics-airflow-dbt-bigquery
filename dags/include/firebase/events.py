"""Firebase / GA4 events: raw_zone.events_intraday_YYYYMMDD -> bronze_product.ga4_events.

The mentor's GA4 export is copied into raw_zone by a BigQuery Data Transfer, one table per day
(day D appears at ~21:00 UTC on D). GA4 can still add late events to a day for ~72 hours, so
each run re-loads the last 3 days. Bronze keeps every event and column unchanged (nested).
"""
from __future__ import annotations

from datetime import date, timedelta

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from include.ads_api.common import DataNotReadyError
from include.bigquery.load import BRONZE_PRODUCT, copy_query_to_partition, ensure_dataset

SOURCE_DATASET = "raw_zone"
FIRST_EVENT_DATE = date(2026, 11, 5)  # first table copied by the transfer
LOOKBACK_DAYS = 3

COPY_SQL = """
SELECT src.*, @shard_date AS _shard_date, @source AS _source, CURRENT_TIMESTAMP() AS _loaded_at
FROM `{source}` AS src
"""


def source_table(client: bigquery.Client, d: date) -> str:
    return f"{client.project}.{SOURCE_DATASET}.events_intraday_{d:%Y%m%d}"


def source_rows(client: bigquery.Client, d: date) -> int:
    """Rows in the day's source table, 0 if the transfer has not created it yet."""
    try:
        return client.get_table(source_table(client, d)).num_rows
    except NotFound:
        return 0


def report_window(run_date: date) -> tuple[date, date]:
    """Event dates to load on run_date: the 3 days before it (never before the first table)."""
    end = run_date - timedelta(days=1)
    return max(end - timedelta(days=LOOKBACK_DAYS - 1), FIRST_EVENT_DATE), end


def copy_day(client: bigquery.Client, d: date) -> int:
    """Copy one day's source table into bronze_product.ga4_events (partition d, overwritten)."""
    if d < FIRST_EVENT_DATE:
        raise ValueError(f"{d} is before the first source table {FIRST_EVENT_DATE}")
    expected = source_rows(client, d)
    if not expected:
        raise DataNotReadyError(f"{source_table(client, d)} does not exist yet or is empty")

    ensure_dataset(client, BRONZE_PRODUCT)
    source = source_table(client, d)  # built from a date, never from free text
    rows = copy_query_to_partition(
        client,
        COPY_SQL.format(source=source),
        table=f"{client.project}.{BRONZE_PRODUCT}.ga4_events",
        partition_date=d,
        partition_field="_shard_date",
        clustering_fields=["event_name"],
        query_parameters=[
            bigquery.ScalarQueryParameter("shard_date", "DATE", d),
            bigquery.ScalarQueryParameter("source", "STRING", source),
        ],
    )
    if rows != expected:
        raise RuntimeError(f"{d}: bronze has {rows} rows, source has {expected}")
    return rows
