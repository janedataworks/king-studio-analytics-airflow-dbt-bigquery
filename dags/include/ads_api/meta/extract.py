"""Meta: list ad accounts, then pull ad x country x day insights for every account."""
from __future__ import annotations

import json
import logging
from datetime import date

from ..base import FetchResult
from . import config
from .client import get_pages, make_client

log = logging.getLogger(__name__)


def fetch_accounts(client) -> list[dict]:
    accounts: list[dict] = []
    for page in get_pages(client, "/me/adaccounts", {"fields": config.ACCOUNT_FIELDS, "limit": config.PAGE_LIMIT}):
        accounts.extend(page)
    return accounts


def fetch_insights(client, account: dict, start: date, end: date) -> list[dict]:
    params = {
        "level": "ad",
        "fields": config.INSIGHT_FIELDS,
        "breakdowns": "country",
        "time_range": json.dumps({"since": start.isoformat(), "until": end.isoformat()}),
        "time_increment": 1,  # one row per day (without it Meta sums the whole range)
        "limit": config.PAGE_LIMIT,
    }
    records: list[dict] = []
    for page in get_pages(client, f"/{account['id']}/insights", params):
        records.extend(page)
    return records


def fetch_meta(start: date, end: date) -> FetchResult:
    client = make_client()
    result = FetchResult()

    accounts = fetch_accounts(client)
    result.reference["meta_ad_accounts"] = [{"id": a["account_id"], "payload": a} for a in accounts]

    for account in accounts:
        records = fetch_insights(client, account, start, end)
        result.rows.extend(
            {"report_date": rec["date_start"], "account_id": account["account_id"], "payload": rec}
            for rec in records
        )
        log.info("meta %s (%s): %d rows", account["account_id"], account.get("name"), len(records))

    log.info("meta: %d accounts, %d rows, %d requests", len(accounts), len(result.rows), client.request_count)
    return result
