"""Meta: authentication, error handling and cursor pagination."""
from __future__ import annotations

from typing import Any, Iterator

from ..base import require_env
from ..http_client import ApiClient, ApiError
from . import config


def classify(status: int, payload: Any, headers: Any) -> float | None:
    """None on success, seconds to wait on rate limit, ApiError otherwise (HTTP 400 + error.code)."""
    err = payload.get("error") if isinstance(payload, dict) else None
    if status == 200 and err is None:
        return None
    if err and err.get("code") == config.RATE_LIMIT_ERROR_CODE:
        return float(config.RATE_LIMIT_WAIT_SECONDS)
    if err:
        raise ApiError(f"meta error code={err.get('code')} subcode={err.get('error_subcode')}: {err.get('message')}")
    raise ApiError(f"meta HTTP {status}: unexpected response")


def make_client() -> ApiClient:
    return ApiClient("meta", classify)


def auth_headers() -> dict[str, str]:
    # Header instead of ?access_token= so the token never appears in our request URLs
    return {"Authorization": f"Bearer {require_env(config.TOKEN_ENV)}"}


def get_pages(client: ApiClient, path: str, params: dict) -> Iterator[list[dict]]:
    """Yield the `data` list of every page, following paging.next until it is absent."""
    headers = auth_headers()
    payload = client.request("GET", f"{config.BASE_URL}{path}", headers=headers, params=params)
    while True:
        yield payload.get("data", [])
        next_url = payload.get("paging", {}).get("next")
        if not next_url:
            return
        # paging.next is a complete URL (it already contains every param): call it unchanged
        payload = client.request("GET", next_url, headers=headers)
