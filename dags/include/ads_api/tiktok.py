"""TikTok: advertisers + ad x country x day reports."""
from __future__ import annotations

import json
import logging
import re

from .common import ApiClient, ApiError, FetchResult, env

log = logging.getLogger(__name__)

BASE_URL = "https://business-api.huydata.com/open_api/v1.3"
HEALTH_URL = "https://business-api.huydata.com/health"

DIMENSIONS = ["ad_id", "stat_time_day", "country_code"]
METRICS = [
    "campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
    "spend", "impressions", "clicks",
    "conversion",            # installs
    "purchase",              # purchases
    "total_purchase_value",  # revenue
]


def classify(status, payload, headers):
    """HTTP is always 200: the body code decides. 40100 = rate limited, wait N s from the message."""
    code = payload.get("code") if isinstance(payload, dict) else None
    if code == 0:
        return None
    if code == 40100:
        m = re.search(r"retry after (\d+)", payload.get("message", ""), re.IGNORECASE)
        return float(m.group(1)) if m else 60.0
    raise ApiError(f"tiktok error code={code}: {payload}")


def fetch_tiktok(start, end) -> FetchResult:
    client = ApiClient("tiktok", classify)
    headers = {"Access-Token": env("TIKTOK_ACCESS_TOKEN")}
    result = FetchResult()

    advertisers = client.request("GET", f"{BASE_URL}/oauth2/advertiser/get/", headers=headers)["data"]["list"]
    result.reference["tiktok_advertisers"] = [{"id": a["advertiser_id"], "payload": a} for a in advertisers]

    for adv in advertisers:
        params = {
            "advertiser_id": adv["advertiser_id"],
            "report_type": "BASIC",
            "data_level": "AUCTION_AD",
            "dimensions": json.dumps(DIMENSIONS),  # list params are sent as JSON strings
            "metrics": json.dumps(METRICS),
            "start_date": str(start),
            "end_date": str(end),
            "page_size": 1000,
        }
        page = 1
        while True:
            data = client.request("GET", f"{BASE_URL}/report/integrated/get/", headers=headers,
                                  params={**params, "page": page})["data"]
            for rec in data.get("list", []):
                result.rows.append({
                    "report_date": rec["dimensions"]["stat_time_day"][:10],  # "YYYY-MM-DD 00:00:00"
                    "account_id": adv["advertiser_id"],
                    "payload": rec,
                })
            if page >= data.get("page_info", {}).get("total_page", 0):
                break
            page += 1

    log.info("tiktok: %d advertisers, %d rows, %d requests", len(advertisers), len(result.rows), client.request_count)
    return result
