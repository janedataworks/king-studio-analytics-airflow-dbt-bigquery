"""Meta (Facebook / Instagram): ad accounts + ad x country x day insights."""
from __future__ import annotations

import json
import logging

from .common import ApiClient, ApiError, FetchResult, env

log = logging.getLogger(__name__)

BASE_URL = "https://graph.huydata.com/v21.0"
HEALTH_URL = "https://graph.huydata.com/health"

ACCOUNT_FIELDS = "id,account_id,name,currency,timezone_name"
INSIGHT_FIELDS = ",".join([
    "account_id", "account_name",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "spend", "impressions", "clicks",
    "actions",        # installs: mobile_app_install, purchases: app_custom_event.fb_mobile_purchase
    "action_values",  # revenue: app_custom_event.fb_mobile_purchase
])


def classify(status, payload, headers):
    """Errors are HTTP 400 + error.code. Code 17 = rate limited (no Retry-After): wait 60 s."""
    err = payload.get("error") if isinstance(payload, dict) else None
    if status == 200 and err is None:
        return None
    if err and err.get("code") == 17:
        return 60.0
    raise ApiError(f"meta error {err}")


def _pages(client, url, headers, params):
    """Yield each page's data, following paging.next (a complete URL) until it is absent."""
    payload = client.request("GET", url, headers=headers, params=params)
    while True:
        yield payload.get("data", [])
        next_url = payload.get("paging", {}).get("next")
        if not next_url:
            return
        payload = client.request("GET", next_url, headers=headers)


def fetch_meta(start, end) -> FetchResult:
    client = ApiClient("meta", classify)
    headers = {"Authorization": f"Bearer {env('META_ACCESS_TOKEN')}"}  # header: token never in our URLs
    result = FetchResult()

    accounts = [a for page in _pages(client, f"{BASE_URL}/me/adaccounts", headers,
                                     {"fields": ACCOUNT_FIELDS, "limit": 500}) for a in page]
    result.reference["meta_ad_accounts"] = [{"id": a["account_id"], "payload": a} for a in accounts]

    params = {
        "level": "ad",
        "fields": INSIGHT_FIELDS,
        "breakdowns": "country",
        "time_range": json.dumps({"since": str(start), "until": str(end)}),
        "time_increment": 1,  # one row per day
        "limit": 500,
    }
    for acc in accounts:
        for page in _pages(client, f"{BASE_URL}/{acc['id']}/insights", headers, params):
            for rec in page:
                result.rows.append({"report_date": rec["date_start"], "account_id": acc["account_id"], "payload": rec})

    log.info("meta: %d accounts, %d rows, %d requests", len(accounts), len(result.rows), client.request_count)
    return result
