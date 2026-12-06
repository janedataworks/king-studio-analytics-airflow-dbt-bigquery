"""Write raw data to BigQuery bronze. Every write replaces whole partitions/tables, so re-runs
never duplicate rows.

bronze_marketing
  meta_ad_insights, tiktok_ad_report, google_ads_ad_report   one row per API record, partition report_date
  meta_ad_accounts, tiktok_advertisers, google_customers,
  google_geo_target_constants                                reference snapshots, replaced every run
  The API record is kept unchanged in a JSON `payload` column; dbt staging parses it.

bronze_product
  ga4_events   GA4 events copied unchanged (nested), partition _shard_date, cluster event_name
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime

from google.cloud import bigquery

log = logging.getLogger(__name__)

BRONZE_MARKETING = "bronze_marketing"
BRONZE_PRODUCT = "bronze_product"

REPORT_TABLES = {"meta": "meta_ad_insights", "tiktok": "tiktok_ad_report", "google": "google_ads_ad_report"}

_PAYLOAD = bigquery.SchemaField("payload", "JSON", mode="REQUIRED")
_LOADED_AT = bigquery.SchemaField("_loaded_at", "TIMESTAMP", mode="REQUIRED")
REPORT_SCHEMA = [
    bigquery.SchemaField("report_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    _PAYLOAD,
    bigquery.SchemaField("_source", "STRING", mode="REQUIRED"),
    _LOADED_AT,
]
REFERENCE_SCHEMA = [
    bigquery.SchemaField("id", "STRING", mode="REQUIRED"),
    _PAYLOAD,
    bigquery.SchemaField("_source", "STRING", mode="REQUIRED"),
    _LOADED_AT,
]


def _day_partition(field: str) -> bigquery.TimePartitioning:
    return bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field=field)


def get_client() -> bigquery.Client:
    # Credentials: GOOGLE_APPLICATION_CREDENTIALS (key mounted from ./secrets)
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.environ["BQ_LOCATION"])


def ensure_dataset(client: bigquery.Client, dataset_id: str) -> None:
    ds = bigquery.Dataset(f"{client.project}.{dataset_id}")
    ds.location = client.location
    ds = client.create_dataset(ds, exists_ok=True)
    if ds.location.lower() != client.location.lower():  # BigQuery cannot join across locations
        raise RuntimeError(f"Dataset {dataset_id} is in {ds.location}, expected {client.location}")


def _load_json(client, records, destination, schema, partition_field=None):
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=_day_partition(partition_field) if partition_field else None,
    )
    client.load_table_from_json(records, destination, job_config=job_config).result()


# --------------------------------------------------------------------------- marketing

def write_report_day(client, platform: str, report_date: date, rows: list, loaded_at: datetime) -> int:
    """Replace the report_date partition of the platform's report table with `rows`."""
    ensure_dataset(client, BRONZE_MARKETING)
    table = f"{client.project}.{BRONZE_MARKETING}.{REPORT_TABLES[platform]}"

    if not rows:
        # No activity that day: clear the partition so a re-run never keeps stale rows
        client.create_table(bigquery.Table(table, schema=REPORT_SCHEMA), exists_ok=True)
        client.query(
            f"DELETE FROM `{table}` WHERE report_date = @d",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("d", "DATE", report_date)]
            ),
        ).result()
        return 0

    records = [
        {"report_date": str(report_date), "account_id": r["account_id"], "payload": r["payload"],
         "_source": platform, "_loaded_at": loaded_at.isoformat()}
        for r in rows
    ]
    # Partition decorator + WRITE_TRUNCATE replaces only this date's partition
    _load_json(client, records, f"{table}${report_date:%Y%m%d}", REPORT_SCHEMA, partition_field="report_date")
    log.info("%s %s: %d rows", REPORT_TABLES[platform], report_date, len(records))
    return len(records)


def write_reference(client, table_name: str, records: list, loaded_at: datetime) -> int:
    """Replace a whole reference table (accounts, geo lookup) with the current snapshot."""
    if not records:
        raise RuntimeError(f"{table_name}: API returned no records, refusing to empty the table")
    ensure_dataset(client, BRONZE_MARKETING)
    rows = [{"id": r["id"], "payload": r["payload"], "_source": table_name, "_loaded_at": loaded_at.isoformat()}
            for r in records]
    _load_json(client, rows, f"{client.project}.{BRONZE_MARKETING}.{table_name}", REFERENCE_SCHEMA)
    log.info("%s: %d rows", table_name, len(rows))
    return len(rows)


# --------------------------------------------------------------------------- product

def copy_query_to_partition(client, sql: str, table: str, partition_date: date, partition_field: str,
                            query_parameters: list, clustering_fields: list | None = None) -> int:
    """Run `sql` and replace one partition of `table` with its result. Returns rows in that partition."""
    job_config = bigquery.QueryJobConfig(
        destination=f"{table}${partition_date:%Y%m%d}",
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=_day_partition(partition_field),
        clustering_fields=clustering_fields,
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],  # new source columns
        query_parameters=query_parameters,
    )
    client.query(sql, job_config=job_config).result()

    count = client.query(
        f"SELECT COUNT(*) AS n FROM `{table}` WHERE {partition_field} = @d",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("d", "DATE", partition_date)]
        ),
    )
    rows = list(count.result())[0]["n"]
    log.info("%s %s: %d rows", table.split(".")[-1], partition_date, rows)
    return rows
