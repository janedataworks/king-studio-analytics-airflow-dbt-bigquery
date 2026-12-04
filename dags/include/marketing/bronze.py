"""Write raw API data to BigQuery bronze.

Two kinds of tables, both keep the source record unchanged in a JSON column:
- report tables: partitioned by report_date; each run overwrites one partition per date (idempotent).
- reference tables (accounts, geo lookup): small snapshots, fully replaced on every run.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime

from google.cloud import bigquery

log = logging.getLogger(__name__)

DATASET = "bronze_marketing"

REPORT_TABLES = {
    "meta": "meta_ad_insights",
    "tiktok": "tiktok_ad_report",
    "google": "google_ads_ad_report",
}
REPORT_SOURCES = {
    "meta": "meta:/act_<id>/insights",
    "tiktok": "tiktok:/report/integrated/get/",
    "google": "google:/customers/<id>/googleAds:searchStream FROM ad_group_ad",
}
REFERENCE_SOURCES = {
    "meta_ad_accounts": "meta:/me/adaccounts",
    "tiktok_advertisers": "tiktok:/oauth2/advertiser/get/",
    "google_customers": "google:googleAds:searchStream FROM customer",
    "google_geo_target_constants": "google:googleAds:searchStream FROM geo_target_constant",
}

REPORT_SCHEMA = [
    bigquery.SchemaField("report_date", "DATE", mode="REQUIRED", description="Report date (UTC) from the source row"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED",
                         description="Meta ad account id / TikTok advertiser_id / Google customer id"),
    bigquery.SchemaField("payload", "JSON", mode="REQUIRED", description="Source API record, unchanged"),
    bigquery.SchemaField("_source", "STRING", mode="REQUIRED", description="Platform and endpoint"),
    bigquery.SchemaField("_loaded_at", "TIMESTAMP", mode="REQUIRED", description="Load time (UTC)"),
]
REFERENCE_SCHEMA = [
    bigquery.SchemaField("id", "STRING", mode="REQUIRED", description="Key of the record (account id / geo id)"),
    bigquery.SchemaField("payload", "JSON", mode="REQUIRED", description="Source API record, unchanged"),
    bigquery.SchemaField("_source", "STRING", mode="REQUIRED", description="Platform and endpoint"),
    bigquery.SchemaField("_loaded_at", "TIMESTAMP", mode="REQUIRED", description="Load time (UTC)"),
]


def get_client() -> bigquery.Client:
    # Credentials: GOOGLE_APPLICATION_CREDENTIALS (service account key mounted from ./secrets)
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.environ["BQ_LOCATION"])


def ensure_dataset(client: bigquery.Client, dataset_id: str = DATASET) -> None:
    dataset = bigquery.Dataset(f"{client.project}.{dataset_id}")
    dataset.location = client.location
    dataset.description = "Bronze: raw marketing API data, loaded by Airflow"
    dataset = client.create_dataset(dataset, exists_ok=True)
    if dataset.location.lower() != client.location.lower():
        raise RuntimeError(f"Dataset {dataset_id} is in {dataset.location}, expected {client.location}")


def ensure_report_table(client: bigquery.Client, platform: str, dataset_id: str = DATASET) -> bigquery.Table:
    ensure_dataset(client, dataset_id)
    table = bigquery.Table(f"{client.project}.{dataset_id}.{REPORT_TABLES[platform]}", schema=REPORT_SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="report_date")
    table.description = f"Bronze: raw {platform} ad x country x day rows ({REPORT_SOURCES[platform]})"
    return client.create_table(table, exists_ok=True)


def overwrite_partition(
    client: bigquery.Client,
    table: bigquery.Table,
    platform: str,
    report_date: date,
    rows: list[dict],
    loaded_at: datetime,
) -> int:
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
            "_source": REPORT_SOURCES[platform],
            "_loaded_at": loaded_at.isoformat(),
        }
        for r in rows
    ]
    job_config = bigquery.LoadJobConfig(
        schema=REPORT_SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="report_date"),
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
    dataset_id: str = DATASET,
) -> int:
    """Replace the whole reference table with the current snapshot."""
    if not records:
        # An empty account list means something is wrong upstream: keep the previous snapshot
        raise RuntimeError(f"{table_name}: API returned no records, refusing to empty the table")
    ensure_dataset(client, dataset_id)
    rows = [
        {"id": r["id"], "payload": r["payload"], "_source": REFERENCE_SOURCES[table_name],
         "_loaded_at": loaded_at.isoformat()}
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
    table.description = f"Bronze: raw reference snapshot ({REFERENCE_SOURCES[table_name]}), replaced every run"
    client.update_table(table, ["description"])
    log.info("%s: %d rows (snapshot replaced)", table_name, len(rows))
    return len(rows)
