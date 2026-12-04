"""TikTok: list advertisers, then pull ad x country x day reports for every advertiser."""
from __future__ import annotations

import json
import logging
from datetime import date

from ..base import FetchResult
from . import config
from .client import get, get_pages, make_client

log = logging.getLogger(__name__)


def fetch_advertisers(client) -> list[dict]:
    return get(client, "/oauth2/advertiser/get/")["list"]


def fetch_report(client, advertiser_id: str, start: date, end: date) -> list[dict]:
    params = {
        "advertiser_id": advertiser_id,
        "report_type": "BASIC",
        "data_level": "AUCTION_AD",
        "dimensions": json.dumps(config.DIMENSIONS),  # list params are sent as JSON strings
        "metrics": json.dumps(config.METRICS),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "page_size": config.PAGE_SIZE,
    }
    records: list[dict] = []
    for page in get_pages(client, "/report/integrated/get/", params):
        records.extend(page)
    return records


def fetch_tiktok(start: date, end: date) -> FetchResult:
    client = make_client()
    result = FetchResult()

    advertisers = fetch_advertisers(client)
    result.reference["tiktok_advertisers"] = [{"id": a["advertiser_id"], "payload": a} for a in advertisers]

    for adv in advertisers:
        advertiser_id = adv["advertiser_id"]
        records = fetch_report(client, advertiser_id, start, end)
        result.rows.extend(
            {
                "report_date": rec["dimensions"]["stat_time_day"][:10],  # "YYYY-MM-DD 00:00:00"
                "account_id": advertiser_id,
                "payload": rec,
            }
            for rec in records
        )
        log.info("tiktok %s (%s): %d rows", advertiser_id, adv.get("advertiser_name"), len(records))

    log.info("tiktok: %d advertisers, %d rows, %d requests", len(advertisers), len(result.rows), client.request_count)
    return result
