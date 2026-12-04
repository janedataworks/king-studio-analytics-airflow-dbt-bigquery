"""Write raw API rows to BigQuery bronze, one partition per report date (overwrite).

Bronze keeps the source record unchanged in a JSON column, plus technical columns.
Re-running the same date replaces that date's partition, so runs are idempotent.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime

from google.cloud import bigquery

log = logging.getLogger(__name__)

DATASET = "bronze_marketing"

TABLES = {
    "meta": "meta_ad_insights",
    "tiktok": "tiktok_ad_report",
    "google": "google_ads_ad_report",
}

SCHEMA = [
    bigquery.SchemaField("report_date", "DATE", mode="REQUIRED", description="Report date (UTC) from the source row"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED",
                         description="Meta ad account id / TikTok advertiser_id / Google customer id"),
    bigquery.SchemaField("payload", "JSON", mode="REQUIRED", description="Source API record, unchanged"),
    bigquery.SchemaField("_source", "STRING", mode="REQUIRED", description="Platform and endpoint"),
    bigquery.SchemaField("_loaded_at", "TIMESTAMP", mode="REQUIRED", description="Load time (UTC)"),
]

SOURCES = {
    "meta": "meta:/act_<id>/insights",
    "tiktok": "tiktok:/report/integrated/get/",
    "google": "google:/customers/<id>/googleAds:searchStream",
}


def get_client() -> bigquery.Client:
    # Credentials: GOOGLE_APPLICATION_CREDENTIALS (service account key mounted from ./secrets)
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.environ["BQ_LOCATION"])


def ensure_table(client: bigquery.Client, platform: str, dataset_id: str = DATASET) -> bigquery.Table:
    dataset = bigquery.Dataset(f"{client.project}.{dataset_id}")
    dataset.location = client.location
    dataset.description = "Bronze: raw marketing API data, loaded by Airflow"
    dataset = client.create_dataset(dataset, exists_ok=True)
    if dataset.location.lower() != client.location.lower():
        raise RuntimeError(f"Dataset {dataset_id} is in {dataset.location}, expected {client.location}")

    table = bigquery.Table(f"{client.project}.{dataset_id}.{TABLES[platform]}", schema=SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="report_date")
    table.description = f"Bronze: raw {platform} ad x country x day rows ({SOURCES[platform]})"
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
        job = client.query(
            f"DELETE FROM `{table_ref}` WHERE report_date = @d",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("d", "DATE", report_date)]
            ),
        )
        job.result()
        log.info("%s %s: 0 rows, partition cleared", table.table_id, report_date)
        return 0

    records = [
        {
            "report_date": report_date.isoformat(),
            "account_id": r["account_id"],
            "payload": r["payload"],
            "_source": SOURCES[platform],
            "_loaded_at": loaded_at.isoformat(),
        }
        for r in rows
    ]
    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="report_date"),
    )
    # Partition decorator + WRITE_TRUNCATE replaces only this date's partition
    destination = f"{table_ref}${report_date:%Y%m%d}"
    client.load_table_from_json(records, destination, job_config=job_config).result()
    log.info("%s %s: %d rows loaded (partition overwritten)", table.table_id, report_date, len(records))
    return len(records)
