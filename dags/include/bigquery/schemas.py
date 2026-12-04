"""Bronze marketing: dataset, table names and schemas.

Report tables:    one row per source record, partitioned by report_date.
Reference tables: small snapshots (accounts, geo lookup), replaced on every run.
Both keep the source record unchanged in a JSON `payload` column; dbt staging parses it.
"""
from google.cloud import bigquery

BRONZE_MARKETING = "bronze_marketing"
BRONZE_MARKETING_DESCRIPTION = "Bronze: raw marketing API data, loaded by Airflow"

# platform -> table
REPORT_TABLES = {
    "meta": "meta_ad_insights",
    "tiktok": "tiktok_ad_report",
    "google": "google_ads_ad_report",
}

# table -> where the data comes from (stored in _source)
SOURCES = {
    "meta_ad_insights": "meta:/act_<id>/insights",
    "tiktok_ad_report": "tiktok:/report/integrated/get/",
    "google_ads_ad_report": "google:googleAds:searchStream FROM ad_group_ad",
    "meta_ad_accounts": "meta:/me/adaccounts",
    "tiktok_advertisers": "tiktok:/oauth2/advertiser/get/",
    "google_customers": "google:googleAds:searchStream FROM customer",
    "google_geo_target_constants": "google:googleAds:searchStream FROM geo_target_constant",
}

_PAYLOAD = bigquery.SchemaField("payload", "JSON", mode="REQUIRED", description="Source API record, unchanged")
_SOURCE = bigquery.SchemaField("_source", "STRING", mode="REQUIRED", description="Platform and endpoint")
_LOADED_AT = bigquery.SchemaField("_loaded_at", "TIMESTAMP", mode="REQUIRED", description="Load time (UTC)")

REPORT_SCHEMA = [
    bigquery.SchemaField("report_date", "DATE", mode="REQUIRED", description="Report date (UTC) from the source row"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED",
                         description="Meta ad account id / TikTok advertiser_id / Google customer id"),
    _PAYLOAD, _SOURCE, _LOADED_AT,
]

REFERENCE_SCHEMA = [
    bigquery.SchemaField("id", "STRING", mode="REQUIRED", description="Key of the record (account id / geo id)"),
    _PAYLOAD, _SOURCE, _LOADED_AT,
]
