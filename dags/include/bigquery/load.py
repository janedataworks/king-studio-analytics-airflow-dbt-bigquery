"""Load raw data into bronze tables.

- overwrite_partition:            replace one report_date partition with API rows (marketing).
- replace_reference:              replace a whole reference snapshot table (marketing).
- overwrite_partition_from_query: replace one partition with the result of a query (product).
Re-running the same date never duplicates rows.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

from google.cloud import bigquery

from .client import ensure_dataset
from .schemas import (
    BRONZE_MARKETING,
    BRONZE_MARKETING_DESCRIPTION,
    REFERENCE_SCHEMA,
    REPORT_SCHEMA,
    SOURCES,
)

log = logging.getLogger(__name__)

_DAY_PARTITION = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="report_date")


def ensure_report_table(client: bigquery.Client, table_name: str, dataset_id: str = BRONZE_MARKETING) -> bigquery.Table:
    ensure_dataset(client, dataset_id, BRONZE_MARKETING_DESCRIPTION)
    table = bigquery.Table(f"{client.project}.{dataset_id}.{table_name}", schema=REPORT_SCHEMA)
    table.time_partitioning = _DAY_PARTITION
    table.description = f"Bronze: raw ad x country x day rows ({SOURCES[table_name]})"
    return client.create_table(table, exists_ok=True)


def overwrite_partition(
    client: bigquery.Client,
    table: bigquery.Table,
    report_date: date,
    rows: list[dict],
    loaded_at: datetime,
) -> int:
    """Replace the report_date partition with `rows` ({"account_id", "payload"}). Returns rows written."""
    table_ref = f"{table.project}.{table.dataset_id}.{table.table_id}"

    if not rows:
        # No activity that day: still clear the partition so a re-run never keeps stale rows
        client.query(
            f"DELETE FROM `{table_ref}` WHERE report_date = @d",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("d", "DATE", report_date)]
            ),
        ).result()
        log.info("%s %s: 0 rows, partition cleared", table.table_id, report_date)
        return 0

    records = [
        {
            "report_date": report_date.isoformat(),
            "account_id": r["account_id"],
            "payload": r["payload"],
            "_source": SOURCES[table.table_id],
            "_loaded_at": loaded_at.isoformat(),
        }
        for r in rows
    ]
    job_config = bigquery.LoadJobConfig(
        schema=REPORT_SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=_DAY_PARTITION,
    )
    # Partition decorator + WRITE_TRUNCATE replaces only this date's partition
    destination = f"{table_ref}${report_date:%Y%m%d}"
    client.load_table_from_json(records, destination, job_config=job_config).result()
    log.info("%s %s: %d rows loaded (partition overwritten)", table.table_id, report_date, len(records))
    return len(records)


def replace_reference(
    client: bigquery.Client,
    table_name: str,
    records: list[dict],
    loaded_at: datetime,
    dataset_id: str = BRONZE_MARKETING,
) -> int:
    """Replace the whole reference table with `records` ({"id", "payload"}). Returns rows written."""
    if not records:
        # An empty account list means something is wrong upstream: keep the previous snapshot
        raise RuntimeError(f"{table_name}: API returned no records, refusing to empty the table")

    ensure_dataset(client, dataset_id, BRONZE_MARKETING_DESCRIPTION)
    rows = [
        {"id": r["id"], "payload": r["payload"], "_source": SOURCES[table_name], "_loaded_at": loaded_at.isoformat()}
        for r in records
    ]
    job_config = bigquery.LoadJobConfig(
        schema=REFERENCE_SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    destination = f"{client.project}.{dataset_id}.{table_name}"
    client.load_table_from_json(rows, destination, job_config=job_config).result()

    table = client.get_table(destination)
    table.description = f"Bronze: raw reference snapshot ({SOURCES[table_name]}), replaced every run"
    client.update_table(table, ["description"])
    log.info("%s: %d rows (snapshot replaced)", table_name, len(rows))
    return len(rows)


def overwrite_partition_from_query(
    client: bigquery.Client,
    sql: str,
    destination: str,
    partition_date: date,
    partition_field: str,
    clustering_fields: list[str] | None = None,
    query_parameters: list | None = None,
) -> int:
    """Run `sql` and replace the `partition_date` partition of `destination` with its result.

    The table is created on the first run (schema taken from the query). New source columns
    are added automatically (ALLOW_FIELD_ADDITION). Returns rows in the partition after the load.
    """
    job_config = bigquery.QueryJobConfig(
        destination=f"{destination}${partition_date:%Y%m%d}",
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field=partition_field
        ),
        clustering_fields=clustering_fields,
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        query_parameters=query_parameters or [],
    )
    client.query(sql, job_config=job_config).result()

    count_job = client.query(
        f"SELECT COUNT(*) AS n FROM `{destination}` WHERE {partition_field} = @d",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("d", "DATE", partition_date)]
        ),
    )
    rows = list(count_job.result())[0]["n"]
    log.info("%s %s: %d rows (partition overwritten)", destination.split(".")[-1], partition_date, rows)
    return rows
