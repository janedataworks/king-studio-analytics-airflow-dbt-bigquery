"""Fetch ad x country x day rows, plus reference data, from Meta, TikTok and Google Ads.

Fields follow "Big Project 2 | Solution" (section 1.9 and 2.2-2.4).

Each fetcher returns a FetchResult:
- rows: raw report records, unchanged, as
      {"report_date": "YYYY-MM-DD", "account_id": "<platform account id>", "payload": <record>}
- reference: raw reference records per bronze table, as {"id": "<key>", "payload": <record>}
      meta_ad_accounts, tiktok_advertisers, google_customers  -> account id -> account (game) name
      google_geo_target_constants                             -> geoTargetConstants/<id> -> ISO-2 country
Parsing (actions, micros, geo ids, names) is left to dbt staging.
"""
from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterator

import requests

from .http_client import ApiClient, ApiError

log = logging.getLogger(__name__)

META_BASE = "https://graph.huydata.com/v21.0"
TIKTOK_BASE = "https://business-api.huydata.com/open_api/v1.3"
GOOGLE_BASE = "https://googleads.huydata.com/v18"
GOOGLE_LOGIN_CUSTOMER_ID = "9990001111"  # King Studio manager account

HEALTH_URLS = {
    "meta": "https://graph.huydata.com/health",
    "tiktok": "https://business-api.huydata.com/health",
    "google": "https://googleads.huydata.com/health",
}


@dataclass
class FetchResult:
    rows: list[dict[str, Any]] = field(default_factory=list)
    reference: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set")
    return value


def latest_report_date(platform: str) -> date:
    """Latest published report date from the platform's /health endpoint (no token, not rate limited)."""
    resp = requests.get(HEALTH_URLS[platform], timeout=30)
    resp.raise_for_status()
    return date.fromisoformat(resp.json()["latest_report_date"])


# --------------------------------------------------------------------------- Meta

META_ACCOUNT_FIELDS = "id,account_id,name,currency,timezone_name"
META_INSIGHT_FIELDS = ",".join([
    "account_id", "account_name",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "spend", "impressions", "clicks",
    "actions",        # installs: mobile_app_install, purchases: app_custom_event.fb_mobile_purchase
    "action_values",  # revenue: app_custom_event.fb_mobile_purchase
])


def _meta_classify(status: int, payload: Any, headers: Any) -> float | None:
    err = payload.get("error") if isinstance(payload, dict) else None
    if status == 200 and err is None:
        return None
    if err and err.get("code") == 17:  # user request limit reached, no Retry-After header
        return 60.0
    if err:
        raise ApiError(f"meta error code={err.get('code')} subcode={err.get('error_subcode')}: {err.get('message')}")
    raise ApiError(f"meta HTTP {status}: unexpected response")


def _meta_pages(client: ApiClient, url: str, headers: dict, params: dict) -> Iterator[list[dict]]:
    payload = client.request("GET", url, headers=headers, params=params)
    while True:
        yield payload.get("data", [])
        next_url = payload.get("paging", {}).get("next")
        if not next_url:
            return
        # paging.next is a complete URL (it already contains every param): call it unchanged
        payload = client.request("GET", next_url, headers=headers)


def fetch_meta(start: date, end: date) -> FetchResult:
    client = ApiClient("meta", _meta_classify)
    headers = {"Authorization": f"Bearer {_env('META_ACCESS_TOKEN')}"}
    result = FetchResult()

    accounts: list[dict] = []
    for page in _meta_pages(client, f"{META_BASE}/me/adaccounts", headers,
                            {"fields": META_ACCOUNT_FIELDS, "limit": 500}):
        accounts.extend(page)
    result.reference["meta_ad_accounts"] = [{"id": a["account_id"], "payload": a} for a in accounts]

    params = {
        "level": "ad",
        "fields": META_INSIGHT_FIELDS,
        "breakdowns": "country",
        "time_range": json.dumps({"since": start.isoformat(), "until": end.isoformat()}),
        "time_increment": 1,  # one row per day (without it Meta sums the whole range)
        "limit": 500,
    }
    for acc in accounts:
        n = 0
        for page in _meta_pages(client, f"{META_BASE}/{acc['id']}/insights", headers, params):
            for rec in page:
                result.rows.append({"report_date": rec["date_start"], "account_id": acc["account_id"], "payload": rec})
                n += 1
        log.info("meta %s (%s): %d rows", acc["account_id"], acc.get("name"), n)
    log.info("meta: %d accounts, %d rows, %d requests", len(accounts), len(result.rows), client.request_count)
    return result


# --------------------------------------------------------------------------- TikTok

TIKTOK_DIMENSIONS = ["ad_id", "stat_time_day", "country_code"]
TIKTOK_METRICS = [
    "campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
    "spend", "impressions", "clicks",
    "conversion",            # installs
    "purchase",              # purchases
    "total_purchase_value",  # revenue
]


def _tiktok_classify(status: int, payload: Any, headers: Any) -> float | None:
    if not isinstance(payload, dict):
        raise ApiError(f"tiktok HTTP {status}: unexpected response")
    code = payload.get("code")  # HTTP is 200 even on errors: the body code decides
    if code == 0:
        return None
    if code == 40100:  # "Too many requests. Please retry after N seconds."
        m = re.search(r"retry after (\d+)", payload.get("message", ""), re.IGNORECASE)
        return float(m.group(1)) if m else 60.0
    raise ApiError(f"tiktok error code={code}: {payload.get('message')}")


def fetch_tiktok(start: date, end: date) -> FetchResult:
    client = ApiClient("tiktok", _tiktok_classify)
    headers = {"Access-Token": _env("TIKTOK_ACCESS_TOKEN")}
    result = FetchResult()

    payload = client.request("GET", f"{TIKTOK_BASE}/oauth2/advertiser/get/", headers=headers)
    advertisers = payload["data"]["list"]
    result.reference["tiktok_advertisers"] = [{"id": a["advertiser_id"], "payload": a} for a in advertisers]

    for adv in advertisers:
        advertiser_id = adv["advertiser_id"]
        params = {
            "advertiser_id": advertiser_id,
            "report_type": "BASIC",
            "data_level": "AUCTION_AD",
            "dimensions": json.dumps(TIKTOK_DIMENSIONS),
            "metrics": json.dumps(TIKTOK_METRICS),
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "page_size": 1000,
        }
        page, n = 1, 0
        while True:
            payload = client.request("GET", f"{TIKTOK_BASE}/report/integrated/get/",
                                     headers=headers, params={**params, "page": page})
            data = payload["data"]
            for rec in data.get("list", []):
                report_date = rec["dimensions"]["stat_time_day"][:10]  # "YYYY-MM-DD 00:00:00"
                result.rows.append({"report_date": report_date, "account_id": advertiser_id, "payload": rec})
                n += 1
            if page >= data.get("page_info", {}).get("total_page", 0):
                break
            page += 1
        log.info("tiktok %s (%s): %d rows", advertiser_id, adv.get("advertiser_name"), n)
    log.info("tiktok: %d advertisers, %d rows, %d requests", len(advertisers), len(result.rows), client.request_count)
    return result


# --------------------------------------------------------------------------- Google Ads

GOOGLE_AD_QUERY = """
SELECT campaign.id, campaign.name, ad_group.id, ad_group.name, ad_group_ad.ad.id, ad_group_ad.ad.name,
       segments.date, segments.geo_target_country,
       metrics.cost_micros, metrics.impressions, metrics.clicks,
       metrics.conversions, metrics.all_conversions, metrics.conversions_value
FROM ad_group_ad
WHERE segments.date BETWEEN '{start}' AND '{end}'
""".strip()
GOOGLE_CUSTOMER_QUERY = (
    "SELECT customer.id, customer.descriptive_name, customer.currency_code, customer.time_zone FROM customer"
)
GOOGLE_GEO_QUERY = (
    "SELECT geo_target_constant.id, geo_target_constant.country_code, geo_target_constant.name "
    "FROM geo_target_constant"
)


def _google_classify(status: int, payload: Any, headers: Any) -> float | None:
    if status == 200:
        return None
    if status == 429:
        try:
            return max(1.0, float(headers.get("Retry-After", 60)))
        except (TypeError, ValueError):
            return 60.0
    err = payload.get("error", {}) if isinstance(payload, dict) else {}
    raise ApiError(f"google HTTP {status} {err.get('status')}: {err.get('message')}")


def _google_search(client: ApiClient, headers: dict, customer_id: str, query: str) -> list[dict]:
    batches = client.request("POST", f"{GOOGLE_BASE}/customers/{customer_id}/googleAds:searchStream",
                             headers=headers, json_body={"query": query})
    return [rec for batch in batches for rec in batch.get("results", [])]  # read every batch


def fetch_google(start: date, end: date) -> FetchResult:
    client = ApiClient("google", _google_classify)
    headers = {
        "Authorization": f"Bearer {_env('GOOGLE_ACCESS_TOKEN')}",
        "developer-token": _env("GOOGLE_DEVELOPER_TOKEN"),
        "login-customer-id": GOOGLE_LOGIN_CUSTOMER_ID,
        "Content-Type": "application/json",
    }
    result = FetchResult()

    payload = client.request("GET", f"{GOOGLE_BASE}/customers:listAccessibleCustomers", headers=headers)
    customer_ids = [name.split("/", 1)[1] for name in payload["resourceNames"]]

    # listAccessibleCustomers has ids only: names come from the customer resource
    customers = []
    for customer_id in customer_ids:
        for rec in _google_search(client, headers, customer_id, GOOGLE_CUSTOMER_QUERY):
            customers.append({"id": customer_id, "payload": rec})
    result.reference["google_customers"] = customers

    # geoTargetConstants/<id> -> ISO-2 country code (static, same for every customer)
    geo = _google_search(client, headers, customer_ids[0], GOOGLE_GEO_QUERY)
    result.reference["google_geo_target_constants"] = [
        {"id": rec["geoTargetConstant"]["id"], "payload": rec} for rec in geo
    ]

    query = GOOGLE_AD_QUERY.format(start=start.isoformat(), end=end.isoformat())
    for customer_id in customer_ids:
        n = 0
        for rec in _google_search(client, headers, customer_id, query):
            result.rows.append({"report_date": rec["segments"]["date"], "account_id": customer_id, "payload": rec})
            n += 1
        log.info("google %s: %d rows", customer_id, n)
    log.info("google: %d customers, %d rows, %d requests", len(customer_ids), len(result.rows), client.request_count)
    return result


FETCHERS: dict[str, Callable[[date, date], FetchResult]] = {
    "meta": fetch_meta,
    "tiktok": fetch_tiktok,
    "google": fetch_google,
}
