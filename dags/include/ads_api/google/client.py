"""Google Ads: authentication (3 headers), error handling and GAQL searchStream."""
from __future__ import annotations

from typing import Any

from ..base import require_env
from ..http_client import ApiClient, ApiError
from . import config


def classify(status: int, payload: Any, headers: Any) -> float | None:
    """None on success, seconds to wait on HTTP 429 (Retry-After), ApiError otherwise."""
    if status == 200:
        return None
    if status == config.RATE_LIMIT_STATUS:
        try:
            return max(1.0, float(headers.get("Retry-After", config.RATE_LIMIT_WAIT_SECONDS)))
        except (TypeError, ValueError):
            return float(config.RATE_LIMIT_WAIT_SECONDS)
    err = payload.get("error", {}) if isinstance(payload, dict) else {}
    raise ApiError(f"google HTTP {status} {err.get('status')}: {err.get('message')}")


def make_client() -> ApiClient:
    return ApiClient("google", classify)


def auth_headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {require_env(config.ACCESS_TOKEN_ENV)}",
        "developer-token": require_env(config.DEVELOPER_TOKEN_ENV),
        "login-customer-id": config.LOGIN_CUSTOMER_ID,
        "Content-Type": "application/json",
    }


def list_customer_ids(client: ApiClient) -> list[str]:
    payload = client.request("GET", f"{config.BASE_URL}/customers:listAccessibleCustomers", headers=auth_headers())
    return [name.split("/", 1)[1] for name in payload["resourceNames"]]  # "customers/123" -> "123"


def search(client: ApiClient, customer_id: str, query: str) -> list[dict]:
    """POST a GAQL query to searchStream and return the rows of every batch."""
    batches = client.request(
        "POST",
        f"{config.BASE_URL}/customers/{customer_id}/googleAds:searchStream",
        headers=auth_headers(),
        json_body={"query": query},
    )
    return [rec for batch in batches for rec in batch.get("results", [])]
