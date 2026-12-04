"""Firebase / GA4 source tables in raw_zone: naming and readiness checks (read only, never modified)."""
from __future__ import annotations

from datetime import date

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from . import config


def source_table_id(project: str, event_date: date) -> str:
    return f"{project}.{config.SOURCE_DATASET}.{config.SOURCE_TABLE_PREFIX}{event_date:%Y%m%d}"


def source_row_count(client: bigquery.Client, event_date: date) -> int | None:
    """Rows in the day's source table, or None if the Data Transfer has not created it yet."""
    try:
        return client.get_table(source_table_id(client.project, event_date)).num_rows
    except NotFound:
        return None


def is_ready(client: bigquery.Client, event_date: date) -> bool:
    rows = source_row_count(client, event_date)
    return rows is not None and rows > 0
