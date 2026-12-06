"""Google Ads: customers (+ names), geo lookup, ad x country x day rows (GAQL searchStream)."""
from __future__ import annotations

import logging

from .common import ApiClient, ApiError, FetchResult, env

log = logging.getLogger(__name__)

BASE_URL = "https://googleads.huydata.com/v18"
HEALTH_URL = "https://googleads.huydata.com/health"
LOGIN_CUSTOMER_ID = "9990001111"  # King Studio manager account

AD_QUERY = """
SELECT campaign.id, campaign.name, ad_group.id, ad_group.name, ad_group_ad.ad.id, ad_group_ad.ad.name,
       segments.date, segments.geo_target_country,
       metrics.cost_micros, metrics.impressions, metrics.clicks,
       metrics.conversions, metrics.all_conversions, metrics.conversions_value
FROM ad_group_ad
WHERE segments.date BETWEEN '{start}' AND '{end}'
"""
CUSTOMER_QUERY = (
    "SELECT customer.id, customer.descriptive_name, customer.currency_code, customer.time_zone FROM customer"
)
GEO_QUERY = (
    "SELECT geo_target_constant.id, geo_target_constant.country_code, geo_target_constant.name"
    " FROM geo_target_constant"
)


def classify(status, payload, headers):
    """HTTP 429 = rate limited, wait Retry-After seconds."""
    if status == 200:
        return None
    if status == 429:
        try:
            return max(1.0, float(headers.get("Retry-After", 60)))
        except (TypeError, ValueError):
            return 60.0
    raise ApiError(f"google HTTP {status}: {payload}")


def fetch_google(start, end) -> FetchResult:
    client = ApiClient("google", classify)
    headers = {
        "Authorization": f"Bearer {env('GOOGLE_ACCESS_TOKEN')}",
        "developer-token": env("GOOGLE_DEVELOPER_TOKEN"),
        "login-customer-id": LOGIN_CUSTOMER_ID,
        "Content-Type": "application/json",
    }
    result = FetchResult()

    def search(customer_id, query):
        batches = client.request("POST", f"{BASE_URL}/customers/{customer_id}/googleAds:searchStream",
                                 headers=headers, json_body={"query": query})
        return [rec for batch in batches for rec in batch.get("results", [])]  # read every batch

    names = client.request("GET", f"{BASE_URL}/customers:listAccessibleCustomers", headers=headers)["resourceNames"]
    customer_ids = [n.split("/", 1)[1] for n in names]  # "customers/123" -> "123"

    # listAccessibleCustomers has ids only: names come from the customer resource
    result.reference["google_customers"] = [
        {"id": cid, "payload": rec} for cid in customer_ids for rec in search(cid, CUSTOMER_QUERY)
    ]
    # geoTargetConstants/<id> -> ISO-2 country, same for every customer
    result.reference["google_geo_target_constants"] = [
        {"id": rec["geoTargetConstant"]["id"], "payload": rec} for rec in search(customer_ids[0], GEO_QUERY)
    ]

    query = AD_QUERY.format(start=start, end=end)
    for cid in customer_ids:
        for rec in search(cid, query):
            result.rows.append({"report_date": rec["segments"]["date"], "account_id": cid, "payload": rec})

    log.info("google: %d customers, %d rows, %d requests", len(customer_ids), len(result.rows), client.request_count)
    return result
