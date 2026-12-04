"""Google Ads: list customers (+ names, geo lookup), then pull ad x country x day rows per customer."""
from __future__ import annotations

import logging
from datetime import date

from ..base import FetchResult
from . import config
from .client import list_customer_ids, make_client, search

log = logging.getLogger(__name__)


def fetch_customers(client, customer_ids: list[str]) -> list[dict]:
    customers = []
    for customer_id in customer_ids:
        for rec in search(client, customer_id, config.CUSTOMER_QUERY):
            customers.append({"id": customer_id, "payload": rec})
    return customers


def fetch_geo_targets(client, customer_id: str) -> list[dict]:
    # Static lookup, the same for every customer: one request is enough
    return [
        {"id": rec["geoTargetConstant"]["id"], "payload": rec}
        for rec in search(client, customer_id, config.GEO_QUERY)
    ]


def fetch_ad_report(client, customer_id: str, start: date, end: date) -> list[dict]:
    return search(client, customer_id, config.AD_QUERY.format(start=start.isoformat(), end=end.isoformat()))


def fetch_google(start: date, end: date) -> FetchResult:
    client = make_client()
    result = FetchResult()

    customer_ids = list_customer_ids(client)
    result.reference["google_customers"] = fetch_customers(client, customer_ids)
    result.reference["google_geo_target_constants"] = fetch_geo_targets(client, customer_ids[0])

    for customer_id in customer_ids:
        records = fetch_ad_report(client, customer_id, start, end)
        result.rows.extend(
            {"report_date": rec["segments"]["date"], "account_id": customer_id, "payload": rec}
            for rec in records
        )
        log.info("google %s: %d rows", customer_id, len(records))

    log.info("google: %d customers, %d rows, %d requests", len(customer_ids), len(result.rows), client.request_count)
    return result
