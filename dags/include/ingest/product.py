"""Product ingest: GA4 events raw_zone.events_intraday_YYYYMMDD -> BigQuery bronze_product.ga4_events.

Bronze keeps every event and every column unchanged (nested event_params, user_properties,
device, geo, ...). Technical columns added: _shard_date (partition), _source, _loaded_at.
Each date's partition is overwritten, so re-runs never duplicate rows.

Run by hand inside the Airflow container:
    docker compose exec airflow-scheduler bash -c \
        "cd /opt/airflow/dags && python -m include.ingest.product"
Options: --run-date YYYY-MM-DD (loads run_date-1), --start/--end YYYY-MM-DD (backfill).
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timedelta, timezone

from google.cloud import bigquery

from include.ads_api.http_client import DataNotReadyError
from include.bigquery.client import ensure_dataset, get_client
from include.bigquery.load import overwrite_partition_from_query
from include.bigquery.schemas import (
    BRONZE_PRODUCT,
    BRONZE_PRODUCT_DESCRIPTION,
    GA4_EVENTS,
    GA4_EVENTS_CLUSTERING,
    GA4_EVENTS_PARTITION_FIELD,
)
from include.ga4 import config
from include.ga4.source import source_row_count, source_table_id

log = logging.getLogger(__name__)

EARLIEST_EVENT_DATE = date.fromisoformat(config.EARLIEST_EVENT_DATE)

# Source table name is built from a validated date, never from free text
COPY_SQL = """
SELECT
  src.*,
  @shard_date        AS _shard_date,
  @source            AS _source,
  CURRENT_TIMESTAMP() AS _loaded_at
FROM `{source_table}` AS src
"""


def event_date_for_run(run_date: date) -> date:
    """A run on run_date loads the previous day's shard (complete since ~21:00 UTC that day)."""
    return run_date - timedelta(days=1)


def ingest_day(event_date: date, client: bigquery.Client | None = None) -> int:
    """Copy one day's GA4 shard into bronze_product.ga4_events. Returns rows loaded."""
    if event_date < EARLIEST_EVENT_DATE:
        raise ValueError(f"{event_date} is before the first available shard {EARLIEST_EVENT_DATE}")

    client = client or get_client()
    expected = source_row_count(client, event_date)
    if not expected:
        raise DataNotReadyError(f"{source_table_id(client.project, event_date)} does not exist yet or is empty")

    ensure_dataset(client, BRONZE_PRODUCT, BRONZE_PRODUCT_DESCRIPTION)
    source = source_table_id(client.project, event_date)
    rows = overwrite_partition_from_query(
        client,
        COPY_SQL.format(source_table=source),
        destination=f"{client.project}.{BRONZE_PRODUCT}.{GA4_EVENTS}",
        partition_date=event_date,
        partition_field=GA4_EVENTS_PARTITION_FIELD,
        clustering_fields=GA4_EVENTS_CLUSTERING,
        query_parameters=[
            bigquery.ScalarQueryParameter("shard_date", "DATE", event_date),
            bigquery.ScalarQueryParameter("source", "STRING", source),
        ],
    )
    if rows != expected:
        raise RuntimeError(f"{event_date}: bronze has {rows} rows, source has {expected}")
    return rows


def ingest_range(start: date, end: date, client: bigquery.Client | None = None) -> dict[date, int]:
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    client = client or get_client()
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    return {d: ingest_day(d, client) for d in days}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Copy GA4 event shards into BigQuery bronze_product")
    parser.add_argument("--run-date", type=date.fromisoformat, help="loads run_date-1 (default: today UTC)")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.start or args.end:
        if not (args.start and args.end):
            parser.error("--start and --end must be given together")
        start, end = args.start, args.end
    else:
        start = end = event_date_for_run(args.run_date or datetime.now(timezone.utc).date())

    for d, n in ingest_range(start, end).items():
        print(f"{d}: {n} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
